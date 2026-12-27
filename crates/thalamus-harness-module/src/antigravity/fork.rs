//! Forks of an Antigravity chat run through the gateway without another agent process.
//!
//! Every planner request of a chat goes through the module's gateway, which keeps the
//! chat's last few as they went out, each with its reply (`gateway/kept.rs`). So a fork
//! needs no agent and writes nothing to one: the gateway sends the fork's request itself,
//! and neither the chat's step journal nor its agent ever sees it.
//!
//! - Prepare saves the newest request the chat had sent in the chat's own folder, with its
//!   answer if it was whole by then, ended its turn and asks for no tool. A chat with no
//!   kept request is refused `fork_base_unavailable` there, before it has a fork id: the
//!   agent builds its requests from its journal in ways the module can't reproduce, so
//!   nothing else can stand in for one.
//! - Every ask reads that saved base, so nothing the chat sends later moves it, and a
//!   module restart changes nothing. It is refused `fork_base_unavailable` when the chat
//!   no longer holds the message at which the fork was prepared.
//! - Routing must admit the chat's account, frozen at the preparation, for each attempt
//!   ([`fork_account`]). A hold or a refusal refuses the ask before anything is sent.
//!   Google's word on that account goes back to routing under the attempt's own admission,
//!   never as a report of the chat's run.
//! - Without an allowlist a tool call ends the fork. With one, the shared runner grants
//!   each send and decides each call.
use super::gateway::fork::{
    load_answers, save_answers, ForkAsk, ForkBase, ForkLane, ForkSent, NotSent, Trust, Turn,
};
use super::gateway::{provider_error, Account, AccountReport};
use super::host::AntigravityHost;
use crate::catalog_trust::{Held, TrustRefusal};
use crate::payer::report::{Row, Usage};
use crate::routing::ForkAccountEvent;
use crate::runner::{
    fork::{
        antigravity::{
            answers_path, base_path, erase_base, report_account, PROVIDER, SESSION_PREFIX,
        },
        base_unavailable,
        claude_code::fork_account,
        fork_answer_row, state, tools, AskRecord, Flight, FlightRecord, ForkBill, ForkHost,
        ForkRecord, ForkReply, Forks, ReplyFinish,
    },
    host::{ToolPosition, ANTIGRAVITY},
    Refusal, Runner, SessionRecord,
};
use crate::upload::Reached;
use cortexkit_role_llm_runner::usage::{RunUsage, StepUsage};
use serde_json::{json, Value};
use std::sync::Arc;

#[async_trait::async_trait]
impl Trust for AntigravityHost {
    async fn check(&self, held: &Held) -> Result<(), TrustRefusal> {
        self.catalog_trust.check(held).await
    }
}

fn account(choice: crate::routing::Choice) -> Account {
    Account {
        account_id: choice.account_id,
        credential_id: choice.credential_id,
        paid_credits: choice.paid_credits,
    }
}

impl AntigravityHost {
    fn lane(&self) -> Result<Arc<ForkLane>, Refusal> {
        self.fork_lane()
            .ok_or_else(|| Refusal::transient("the Antigravity gateway isn't running"))
    }

    /// The fork's earlier questions with the item each answer is repeated as: as Google
    /// sent it when that was saved, else the answer's text.
    async fn turns(&self, runner: &Runner, fork: &ForkRecord) -> Vec<Turn> {
        let mut saved = match answers_path(runner, fork) {
            Ok(Some(path)) if !fork.branch.is_empty() => {
                tokio::task::spawn_blocking(move || load_answers(&path))
                    .await
                    .ok()
                    .and_then(|read| {
                        read.inspect_err(|error| {
                            tracing::warn!(target: "runner", %error,
                                "a fork's saved answers can't be read; their text is repeated");
                        })
                        .ok()
                    })
                    .unwrap_or_default()
            }
            _ => Default::default(),
        };
        fork.branch
            .iter()
            .flat_map(|ask_id| {
                // One at a time, so a question is never paired with another's answer.
                let mut one = fork.clone();
                one.branch = vec![ask_id.clone()];
                runner
                    .fork_branch(&one)
                    .into_iter()
                    .map(|(question, text)| {
                        let answer = saved.remove(ask_id).or_else(|| {
                            (!text.is_empty())
                                .then(|| json!({"role": "model", "parts": [{"text": text}]}))
                        });
                        (question, answer)
                    })
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    /// Save `sent`'s answer for the fork's later questions as Google sent it. After a failed
    /// save they repeat the text alone, which the runner's own record holds, without the
    /// thinking and Google's signature.
    async fn save_answer(&self, runner: &Runner, fork: &ForkRecord, ask_id: &str, sent: &ForkSent) {
        if matches!(sent.finish, ReplyFinish::ModelError) {
            return;
        }
        let (Some(item), Ok(Some(path))) = (sent.reply.finished_item(), answers_path(runner, fork))
        else {
            return;
        };
        let ask_id = ask_id.to_owned();
        let saved = tokio::task::spawn_blocking(move || {
            let mut answers = load_answers(&path)?;
            answers.insert(ask_id, item);
            save_answers(&path, &answers)
        })
        .await;
        if !matches!(saved, Ok(Ok(()))) {
            tracing::warn!(target: "runner", fork = %fork.fork_id,
                "a fork's answer couldn't be saved as it came");
        }
    }
}

#[async_trait::async_trait]
impl ForkHost for AntigravityHost {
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

    /// The model of the chat's newest kept request, which a fork prepared now is based on;
    /// else the one the chat was opened with.
    async fn session_model(&self, session: &SessionRecord, _head: &str) -> Option<Value> {
        let model = self
            .fork_lane()
            .and_then(|lane| lane.newest_model(&session.launch.session_ref))
            .or_else(|| session.launch.model.as_ref().map(|model| model.id.clone()))?;
        Some(json!({"providerID": PROVIDER, "id": model}))
    }

    async fn served_base(
        &self,
        _runner: &Runner,
        session: &SessionRecord,
        _at: &str,
    ) -> Result<(), Refusal> {
        if self.lane()?.has_base(&session.launch.session_ref) {
            Ok(())
        } else {
            Err(base_unavailable(
                "no model request of the chat is kept since the module started",
            ))
        }
    }

    /// Save this fork's base beside the chat's files, never on the chat's request path.
    async fn prepare(
        &self,
        runner: &Runner,
        _session: &SessionRecord,
        record: &ForkRecord,
    ) -> Result<(), Refusal> {
        let lane = self.lane()?;
        let deadline = tokio::time::Instant::now() + self.forks().ask_limit();
        let base = lane
            .wait_base(&record.session_ref, record.based_at_ms, deadline)
            .await
            .ok_or_else(|| base_unavailable("the chat's newest model request isn't kept"))?;
        // The account frozen with the fork is the one routing admitted last. Before the
        // first request on a newly admitted account, that isn't the base's yet.
        let frozen = record.account.as_ref();
        if frozen.is_some_and(|frozen| {
            let base = base.account();
            frozen.account_id != base.account_id || frozen.credential_id != base.credential_id
        }) {
            return Err(base_unavailable(
                "the chat is moving to another account; its newest model request used the last one",
            ));
        }
        let path = base_path(runner, record)?
            .ok_or_else(|| Refusal::transient("the Antigravity chat's folder isn't known"))?;
        let (head, fork_id) = (record.head.clone(), record.fork_id.clone());
        tokio::task::spawn_blocking(move || lane.save_base(&base, &path, &head, &fork_id))
            .await
            .map_err(|_| Refusal::transient("saving the Antigravity fork's base did not finish"))?
            .map_err(|error| {
                tracing::warn!(target: "runner", fork = %record.fork_id, %error,
                    "could not save the Antigravity fork's base");
                Refusal::transient("the Antigravity fork's base couldn't be saved")
            })
    }

    /// The flight's step names the message the chat had stored at the fork's preparation,
    /// which it must still hold for the fork to have a base.
    fn flight(
        &self,
        _runner: &Runner,
        fork: &ForkRecord,
        ask_id: &str,
        _question: &str,
        record: &FlightRecord,
    ) -> Arc<Flight> {
        let step = json!({"at": fork.at, "based_at_ms": fork.based_at_ms});
        Arc::new(Flight::of(fork, ask_id, record, step, Value::Null))
    }

    /// Read the fork's base, have routing admit the chat's account, and send the question
    /// through the gateway.
    async fn turn(
        &self,
        runner: &Runner,
        fork: &ForkRecord,
        flight: &Arc<Flight>,
        question: &str,
    ) -> Result<ForkReply, Refusal> {
        let lane = self.lane()?;
        let deadline = tokio::time::Instant::now() + self.forks().ask_limit();
        let mut stop = flight.stop.subscribe();
        let failed = || Ok(ForkReply::failed(RunUsage::new()));
        let unavailable = || base_unavailable("the fork's prepared base isn't available");
        let path = base_path(runner, fork)?.ok_or_else(unavailable)?;
        let (head, fork_id) = (fork.head.clone(), fork.fork_id.clone());
        let base = tokio::select! {
            biased;
            _ = stop.wait_for(|stopped| *stopped) => return failed(),
            saved = tokio::task::spawn_blocking(move || ForkBase::load(&path, &head, &fork_id)) => {
                saved.ok().and_then(Result::ok).ok_or_else(unavailable)?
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
        let branch = self.turns(runner, fork).await;
        let max_tokens = runner
            .session(&fork.session_ref)
            .ok()
            .flatten()
            .and_then(|session| {
                crate::runner::run_params::of_session(&session.frozen).max_output_tokens
            });
        let ask = ForkAsk {
            session_ref: &fork.session_ref,
            fork_session: &fork.child,
            run_id: &flight.run_id,
            branch: &branch,
            question,
            max_tokens,
            account: flight.admitted().map(|admitted| account(admitted.account)),
            limit: deadline.saturating_duration_since(tokio::time::Instant::now()),
            stop: &flight.stop,
            trust: self,
        };
        if let Some(run) = tool_run {
            // The runner owns the deadline and gives a stopped send time to report its usage.
            let tools = ToolAsk {
                host: self,
                runner,
                fork,
                flight,
                policy: &run.policy,
            };
            return lane.ask_with_tools(&base, ask, tools).await;
        }
        runner.fork_grant_legacy_step(flight)?;
        let sent = match lane.ask(&base, &ask).await {
            Ok(sent) => sent,
            Err(why) => {
                runner.fork_step_not_bought(flight, 1)?;
                if let NotSent::Untrusted(refusal) = why {
                    return Err(refusal.refusal());
                }
                tracing::warn!(target: "runner", fork = %fork.fork_id, %why,
                    "a fork's request couldn't be sent; the question fails");
                return failed();
            }
        };
        note_unbought(runner, flight, 1, &sent)?;
        tracing::info!(target: "runner", fork = %fork.fork_id, attempt = flight.attempt,
            status = ?sent.status, answer_joins = base.answer_joins(), model = %base.model(),
            "a fork's request was sent through the Antigravity gateway");
        tell_routing(runner, flight, 1, &sent);
        self.save_answer(runner, fork, &flight.ask_id, &sent).await;
        let mut reply = sent_reply(&sent);
        reply.payer = payer_row_of(runner, fork, flight, &sent);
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
        erase_base(runner, fork)
    }
}

/// The gateway's link to the shared runner for one question that may use tools.
pub(crate) struct ToolAsk<'a> {
    host: &'a AntigravityHost,
    runner: &'a Runner,
    fork: &'a ForkRecord,
    flight: &'a Flight,
    pub(crate) policy: &'a tools::AskPolicy,
}

impl ToolAsk<'_> {
    pub(crate) fn base(&self, generation: Option<u64>) {
        self.runner.fork_tool_base(
            ANTIGRAVITY,
            &self.flight.fork_id,
            &self.flight.run_id,
            generation,
        );
    }

    pub(crate) async fn step(&self) -> Result<Value, Refusal> {
        let answer = self
            .runner
            .fork_step_for(ANTIGRAVITY, &self.flight.fork_id, &self.flight.run_id)
            .await;
        match self.flight.refusal() {
            Some(refusal) => Err(refusal),
            None => Ok(answer),
        }
    }

    pub(crate) fn account(&self) -> Option<Account> {
        self.flight
            .admitted()
            .map(|admitted| account(admitted.account))
    }

    /// Record what `step`'s request cost, before any of its calls runs.
    pub(crate) fn report(
        &self,
        step: u64,
        sent: &ForkSent,
        body: &super::gateway::fork::ForkBody,
    ) -> Result<bool, Refusal> {
        note_unbought(self.runner, self.flight, step, sent)?;
        tell_routing(self.runner, self.flight, step, sent);
        let payer = payer_row_of(self.runner, self.fork, self.flight, sent);
        if *self.flight.stop.borrow()
            && matches!(sent.status, None | Some(200))
            && sent.outcome != crate::payer::report::names::COMPLETED
            && (sent.status.is_some() || sent.progress.reached() != Reached::Nothing)
        {
            let counts = reported_usage(sent);
            let request = counts
                .input
                .is_none()
                .then(|| {
                    let parts = std::iter::once(body.contents().get()).chain(
                        ["systemInstruction", "tools"]
                            .into_iter()
                            .filter_map(|name| {
                                body.member(name).map(serde_json::value::RawValue::get)
                            }),
                    );
                    tools::ReplyRequest::from_payload(&sent.model, parts)
                })
                .flatten();
            return self.runner.fork_cut_report(
                self.flight,
                step,
                tools::CutStep {
                    provider: PROVIDER,
                    model: &sent.model,
                    counts,
                    content: sent.reply.cut_content(),
                    reply_began: sent
                        .reply
                        .response_id
                        .as_deref()
                        .is_some_and(|id| !id.is_empty()),
                    output_includes_reasoning: false,
                    request,
                    payer,
                },
            );
        }
        self.runner.fork_step_report(
            ANTIGRAVITY,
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
        position: Option<ToolPosition>,
    ) -> crate::native_tools::Outcome {
        self.runner
            .fork_tool_execute(
                ANTIGRAVITY,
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

    /// The question's answer, saved for the fork's later questions.
    pub(crate) async fn reply(&self, sent: &ForkSent) -> ForkReply {
        self.host
            .save_answer(self.runner, self.fork, &self.flight.ask_id, sent)
            .await;
        sent_reply(sent)
    }
}

fn note_unbought(
    runner: &Runner,
    flight: &Flight,
    step: u64,
    sent: &ForkSent,
) -> Result<(), Refusal> {
    if (sent.progress.reached() == Reached::Nothing && sent.status.is_none())
        || sent
            .status
            .is_some_and(|status| (400..500).contains(&status) && status != 408)
    {
        runner.fork_step_not_bought(flight, step)?;
    }
    Ok(())
}

fn tell_routing(runner: &Runner, flight: &Flight, step: u64, sent: &ForkSent) {
    let event = match sent.refused {
        None | Some(AccountReport::Served) => return,
        Some(AccountReport::Exhausted { resets_at_ms }) => {
            let pool = provider_error::quota_pool(&sent.model, resets_at_ms, crate::now().0);
            ForkAccountEvent::Exhausted {
                limit_window: pool.as_ref().map(|(window, _)| *window),
                pool: pool.map(|(_, pool)| pool),
                resets_at_ms,
            }
        }
        Some(AccountReport::TransientBackoff { retry_at_ms }) => ForkAccountEvent::Backoff {
            account_id: sent.account.account_id.clone(),
            credential_id: sent.account.credential_id.clone(),
            retry_at_ms,
        },
        Some(AccountReport::SignedOut) => ForkAccountEvent::SignedOut,
    };
    report_account(runner, flight, step, event);
}

/// The counts as the chat's own steps report them: what came from the cache apart from the
/// rest of the prompt, and the thinking within the output.
fn step_usage(sent: &ForkSent) -> StepUsage {
    let counts = &sent.reply.usage;
    let mut step = StepUsage::unreported();
    step.input_tokens = counts.uncached();
    step.cached_input_tokens = counts.cached;
    step.output_tokens = counts
        .output
        .map(|output| output.saturating_add(counts.thinking.unwrap_or(0)));
    step.reasoning_tokens = counts.thinking;
    step
}

fn sent_reply(sent: &ForkSent) -> ForkReply {
    let mut usage = RunUsage::new();
    if sent.reply.usage.reported() || sent.finish != ReplyFinish::ModelError {
        usage.record_step(PROVIDER, &sent.model, None, step_usage(sent));
    }
    if sent.finish == ReplyFinish::ModelError {
        return ForkReply::failed(usage);
    }
    ForkReply {
        text: sent.reply.answer(),
        effort_applied: None,
        finish: sent.finish,
        usage,
        messages: Vec::new(),
        payer: None,
    }
}

/// The payer row of a fork's request: under the fork's own session, with the login it went
/// out on and Google's counts, the thinking apart from the output as on the chat's rows.
fn payer_row(fork: &ForkRecord, run_id: &str, sent: &ForkSent) -> Row {
    let counts = &sent.reply.usage;
    fork_answer_row(
        fork,
        ForkBill {
            harness: crate::payer::ANTIGRAVITY,
            run_id,
            provider: PROVIDER,
            model: &sent.model,
            credential_id: sent.account.credential_id.clone(),
            account_id: Some(sent.account.account_id.clone()),
            paid_credits: sent.account.paid_credits,
            charge_basis: None,
            outcome: sent.outcome,
            provider_request_id: sent.request_id.clone(),
            provider_response_id: sent.reply.response_id.clone(),
            usage: counts.reported().then(|| reported_usage(sent)),
        },
    )
}

fn reported_usage(sent: &ForkSent) -> Usage {
    let counts = &sent.reply.usage;
    Usage {
        input: counts.uncached(),
        output: counts.output,
        cache_read: counts.cached,
        reasoning: counts.thinking,
        reasoning_included_in_output: counts.thinking.map(|_| false),
        ..Usage::default()
    }
}

/// The row, when the payer store is open and Google got at least some of the request.
fn payer_row_of(
    runner: &Runner,
    fork: &ForkRecord,
    flight: &Flight,
    sent: &ForkSent,
) -> Option<Row> {
    if sent.status.is_none() && sent.progress.reached() == Reached::Nothing {
        return None;
    }
    let payer = runner.payer()?;
    // Declared before its first row, should the prepare's declaration have failed.
    payer.observe_fork(fork);
    Some(payer_row(fork, &flight.run_id, sent))
}

#[cfg(test)]
mod tests;
