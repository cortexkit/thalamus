//! Pi head forks send model requests without changing the head session.
//!
//! The extension inside the head's Pi keeps the head's last few model requests as they
//! went out, and makes a fork's model request itself, outside Pi's agent loop: the head's
//! request as of the fork's preparation, its finished answer, the fork's branch and the
//! question. Nothing is written to the head. The module drives it:
//!
//! - Prepare creates nothing on the host. The fork's own session (`pi-fork-<id>`) names
//!   its model request to the auth plugin and to billing.
//! - An ask writes `/thalamus-fork <fork_id> <attempt> <run_id>` to the head's Pi as a `prompt`.
//!   Pi runs an extension command at once, even while the head streams, and stores
//!   nothing of it. The extension takes the question (`/pi/fork/take`). A tool-aware run
//!   then asks for each send, reporting the reply before forwarding its calls, and hands
//!   back its final answer only once (`/pi/fork/answer`).
//! - The auth plugin asks for the fork's account on the head's routing route, naming the
//!   fork's session (`fork_session`); it is answered from the attempt's admission, never
//!   from routing's own pick.
//! - The module bills each answered request itself. For tool-aware runs it records each
//!   reply before any call can block the final answer.
//!
//! An attempt the module stops waiting for (past [`crate::runner::fork::ASK_LIMIT`]) is stopped with
//! `/thalamus-fork-stop <fork_id> <attempt> <run_id>` and answered `model_error`;
//! any later reply from the extension is dropped.
use super::PiHeadHost;
use crate::runner::{
    fork::{
        pi::{remove_base, SESSION_PREFIX},
        state, unsupported, AskRecord, Flight, FlightRecord, ForkHost, ForkRecord, ForkReply,
        Forks, REFUSALS,
    },
    Refusal, Runner, SessionRecord,
};
use cortexkit_role_llm_runner::usage::RunUsage;
use serde_json::{json, Value};
use std::sync::Arc;

/// The extension command that answers a fork's question, and the one that stops it.
const FORK_COMMAND: &str = "/thalamus-fork";
const STOP_COMMAND: &str = "/thalamus-fork-stop";

/// How often an ask looks whether the extension has answered.
const ANSWER_POLL: std::time::Duration = std::time::Duration::from_millis(20);

/// The refusal of an ask on a head whose Pi isn't bound to the module now: the caller
/// may ask again once it is.
fn pi_unavailable(fork: &ForkRecord) -> Refusal {
    tracing::warn!(target: "runner", fork = %fork.fork_id,
        "a fork's head Pi is unavailable");
    Refusal::transient("the head's Pi is unavailable")
}

#[async_trait::async_trait]
impl ForkHost for PiHeadHost {
    fn forks(&self) -> &Arc<Forks> {
        self.fork_flights()
    }

    fn fork_session(&self, id: &str) -> String {
        format!("{SESSION_PREFIX}{id}")
    }

    /// The question has no message of its own anywhere: the branch lists the fork's
    /// answered asks by their ids, and the extension is told their text.
    fn question_entry(&self, ask_id: &str) -> String {
        ask_id.to_owned()
    }

    /// Only a Pi whose extension said at attach that it answers forks has the command;
    /// in any other the line would reach the model as a message.
    fn serves(&self, session: &SessionRecord) -> Result<(), Refusal> {
        match self.fork_link(&session.key) {
            Some((_, false)) => Err(unsupported()),
            _ => Ok(()),
        }
    }

    async fn session_model(&self, session: &SessionRecord, _head: &str) -> Option<Value> {
        let ((provider, id), _) = self.fork_model(&session.key)?;
        Some(json!({"providerID": provider, "id": id}))
    }

    async fn prepare(
        &self,
        _runner: &Runner,
        session: &SessionRecord,
        record: &ForkRecord,
    ) -> Result<(), Refusal> {
        match self.fork_link(&session.key) {
            Some((_, false)) => Err(unsupported()),
            Some((Some(_), true)) => Ok(()),
            _ => Err(pi_unavailable(record)),
        }
    }

    /// The flight's step is what the extension takes for the attempt (`ForkTake` in
    /// pi-extension/thalamus/wire.ts).
    fn flight(
        &self,
        runner: &Runner,
        fork: &ForkRecord,
        ask_id: &str,
        question: &str,
        record: &FlightRecord,
    ) -> Arc<Flight> {
        let mut take = json!({
            "fork_id": fork.fork_id,
            "attempt": record.attempt,
            "run_id": record.run_id,
            "session": fork.child,
            "head": fork.head,
            "based_at_ms": fork.based_at_ms,
            "at": fork.at,
            "model": {"provider": fork.model["providerID"], "id": fork.model["id"]},
            "question": question,
            "asked_before": !fork.branch.is_empty() || runner.fork_store().read(&fork.session_ref, |tx| {
                tx.fork_asks::<AskRecord>(&fork.fork_id)
            }).map_or(true, |asks| asks.iter().any(|(_, ask)| ask.answer.is_some())),
            "branch": runner
                .fork_branch(fork)
                .into_iter()
                .map(|(question, answer)| json!({"question": question, "answer": answer}))
                .collect::<Vec<_>>(),
        });
        if let Some(hint) = record.effort_hint {
            take["effort"] = json!(hint.effort);
            take["requires_adaptive"] = json!(hint.requires_adaptive);
        }
        // The lower of the head's output cap and the model's own limit, as OpenCode 2's
        // plugin takes it for a fork's request.
        let session = runner.session(&fork.session_ref).ok().flatten();
        let cap = session.as_ref().and_then(|session| {
            crate::runner::run_params::of_session(&session.frozen).max_output_tokens
        });
        let limit = session
            .as_ref()
            .and_then(|session| self.fork_model(&session.key))
            .filter(|((provider, id), _)| {
                fork.model["providerID"] == provider.as_str() && fork.model["id"] == id.as_str()
            })
            .and_then(|(_, limit)| limit);
        if let Some(max_tokens) = [cap, limit].into_iter().flatten().min() {
            take["max_tokens"] = json!(max_tokens);
        }
        // A fork carried across a restart can still have Pi's provider in its frozen
        // account. Routing needs the fleet name, but the extension needs Pi's name
        // to find the registry model used by the head's saved request.
        let account = fork.account.clone().map(|mut account| {
            account.provider =
                crate::runner::pi_model::fleet_provider(&account.provider).to_owned();
            account
        });
        Arc::new(Flight::new(
            fork.fork_id.clone(),
            ask_id.to_owned(),
            record.attempt,
            record.run_id.clone(),
            fork.session_ref.clone(),
            fork.child.clone(),
            take,
            account,
            Value::Null,
        ))
    }

    /// Write the fork command to the head's Pi and wait for the extension's answer.
    async fn turn(
        &self,
        runner: &Runner,
        fork: &ForkRecord,
        flight: &Arc<Flight>,
        _question: &str,
    ) -> Result<ForkReply, Refusal> {
        let session = {
            // The flight now keeps this head from being parked. Wait out any park that
            // already took the session lock, so the resulting parked head is awakened.
            let _guard = runner.lock(&fork.session_ref).await;
            runner
                .session(&fork.session_ref)?
                .ok_or_else(|| pi_unavailable(fork))?
        };
        if session.parked && session.launch.private_host_paths.is_some() {
            runner.awaken(&fork.session_ref).await?;
        }
        let rpc = match self.fork_link(&session.key) {
            Some((_, false)) => return Err(unsupported()),
            Some((Some(rpc), true)) => rpc,
            _ => return Err(pi_unavailable(fork)),
        };
        let line = format!(
            "{FORK_COMMAND} {} {} {}",
            fork.fork_id, flight.attempt, flight.run_id
        );
        match rpc.command(&line).await {
            Ok(()) => {}
            Err(
                crate::pi_hosted::rpc::RpcError::Closed
                | crate::pi_hosted::rpc::RpcError::NotWritten,
            ) => return Err(pi_unavailable(fork)),
            // Pi got the line and refused it, or didn't answer: no question was asked.
            Err(error) => {
                tracing::warn!(target: "runner", fork = %fork.fork_id, %error,
                    "the head's Pi didn't take a fork's question");
                return Ok(ForkReply::failed(RunUsage::new()));
            }
        }
        let limit = self.forks().ask_limit();
        let mut stopped = flight.stop.subscribe();
        let started = tokio::time::Instant::now();
        loop {
            if let Some(reply) = flight.take_reply() {
                return Ok(reply);
            }
            if let Some(refusal) = flight.refusal() {
                if REFUSALS.contains(&refusal.code.as_str()) {
                    return Err(refusal);
                }
                tracing::warn!(target: "runner", fork = %fork.fork_id, code = %refusal.code,
                    "the extension couldn't make a fork's model request; the question fails");
                return Ok(ForkReply::failed(RunUsage::new()));
            }
            // The command reply only accepted the ask. After the pipe ends, there is
            // no point waiting for a model answer the extension hasn't handed back.
            if rpc.is_closed() {
                return Err(pi_unavailable(fork));
            }
            // Tool-aware runs already have a deadline that starts before the command.
            if flight.tool_run.get().is_none() && started.elapsed() > limit {
                tracing::warn!(target: "runner", fork = %fork.fork_id,
                    "a fork's question took too long; its request is stopped");
                stop(&rpc, fork, flight).await;
                return Ok(ForkReply::failed(RunUsage::new()));
            }
            let stopping = tokio::select! {
                _ = stopped.wait_for(|stopped| *stopped) => true,
                _ = tokio::time::sleep(ANSWER_POLL) => false,
            };
            if stopping {
                stop(&rpc, fork, flight).await;
                return Ok(ForkReply::failed(RunUsage::new()));
            }
        }
    }

    /// The last instance waited for the extension's answer, which this one can't take:
    /// the extension hands it only to the call it was asked by. The attempt is stopped,
    /// should it still run, and answered `model_error`, as one whose answer never came.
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
        if let Ok(Some(session)) = runner.session(&fork.session_ref) {
            if let Some((Some(rpc), true)) = self.fork_link(&session.key) {
                stop(&rpc, fork, &flight).await;
            }
        }
        tracing::info!(target: "runner", fork = %fork.fork_id, ask = %ask_id,
            "a fork's question in flight at restart has no answer to wait for; it failed");
        Ok((flight, Ok(ForkReply::failed(RunUsage::new()))))
    }

    /// Stop the request of the question the fork is asking now, if any.
    async fn interrupt(&self, runner: &Runner, fork: &ForkRecord) {
        let Some(flight) = self.forks().flying(&fork.fork_id) else {
            return;
        };
        let Ok(Some(session)) = runner.session(&fork.session_ref) else {
            return;
        };
        if let Some((Some(rpc), true)) = self.fork_link(&session.key) {
            stop(&rpc, fork, &flight).await;
        }
    }

    async fn end(&self, runner: &Runner, fork: &ForkRecord) -> bool {
        remove_base(runner, fork)
    }
}

/// Stop only this run; two consecutive asks can have the same attempt number.
async fn stop(rpc: &crate::pi_hosted::rpc::PiRpc, fork: &ForkRecord, flight: &Flight) {
    flight.stop.send_replace(true);
    let attempt = flight.attempt;
    let line = format!(
        "{STOP_COMMAND} {} {attempt} {}",
        fork.fork_id, flight.run_id
    );
    if let Err(error) = rpc.command(&line).await {
        tracing::warn!(target: "runner", fork = %fork.fork_id, attempt, %error,
            "a fork's request couldn't be stopped");
    }
}
