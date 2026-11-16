//! Forks on Pi heads (the design note `pi-forks.md`).
//!
//! The extension inside the head's Pi keeps the head's last few model requests as they
//! went out, and makes a fork's model request itself, outside Pi's agent loop: the head's
//! request as of the fork's preparation, its finished answer, the fork's branch and the
//! question. Nothing is written to the head. The module drives it:
//!
//! - Prepare creates nothing on the host. The fork's own session (`pi-fork-<id>`) names
//!   its model request to the auth plugin and to billing.
//! - An ask writes `/thalamus-fork <fork_id> <attempt>` to the head's Pi as a `prompt`.
//!   Pi runs an extension command at once, even while the head streams, and stores
//!   nothing of it. The extension takes the attempt's question (`/pi/fork/take`), which
//!   passes the attempt's checks first: its base still stands and routing admitted the
//!   head's account. It then hands the model's answer back (`/pi/fork/answer`).
//! - The auth plugin asks for the fork's account on the head's routing route, naming the
//!   fork's session (`fork_session`); it is answered from the attempt's admission, never
//!   from routing's own pick.
//! - The module bills each answered request itself, with one `fork_answer` payer row
//!   written with the answer.
//!
//! An attempt the module stops waiting for (past [`super::ASK_LIMIT`]) is stopped with
//! `/thalamus-fork-stop <fork_id> <attempt>` and answered `model_error`, as OpenCode 2's
//! is; whatever the extension sends for it later is dropped.
use super::*;
use crate::payer::report::{kinds, ModelUsage, Report, Row, Usage};
use crate::pi_head::PiHeadHost;
use cortexkit_role_llm_runner::usage::StepUsage;

/// What a Pi fork's own session id starts with. The session names the fork's model
/// request to the auth plugin and to billing; no Pi or journal ever holds it.
pub(crate) const SESSION_PREFIX: &str = "pi-fork-";

/// Whether `session` is a Pi fork's own session.
pub(crate) fn is_fork_session(session: &str) -> bool {
    session.starts_with(SESSION_PREFIX)
}

/// The extension command that answers a fork's question, and the one that stops it.
const FORK_COMMAND: &str = "/thalamus-fork";
const STOP_COMMAND: &str = "/thalamus-fork-stop";

/// How often an ask looks whether the extension has answered.
const ANSWER_POLL: std::time::Duration = std::time::Duration::from_millis(20);

/// The refusal of an ask on a head whose Pi isn't bound to the module now: the caller
/// may ask again once it is.
fn pi_unavailable(fork: &ForkRecord) -> Refusal {
    tracing::warn!(target: "runner", fork = %fork.fork_id,
        "a fork's question couldn't reach its head's Pi");
    Refusal::transient("the head's Pi is unavailable")
}

/// A take or routing answer refusing the extension: `code` and why.
fn refused(code: &str, message: &str) -> Value {
    json!({"refused": {"code": code, "message": message}})
}

/// The refusal of an extension call about an attempt the module no longer waits for.
const NOT_WAITING: &str = "fork_not_asking";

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
            "session": fork.child,
            "head": fork.head,
            "based_at_ms": fork.based_at_ms,
            "at": fork.at,
            "model": {"provider": fork.model["providerID"], "id": fork.model["id"]},
            "question": question,
            "branch": runner.pi_fork_branch(fork),
        });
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
        Arc::new(Flight::new(
            fork.fork_id.clone(),
            ask_id.to_owned(),
            record.attempt,
            record.run_id.clone(),
            fork.session_ref.clone(),
            fork.child.clone(),
            take,
            fork.account.clone(),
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
        let session = runner
            .session(&fork.session_ref)?
            .ok_or_else(|| pi_unavailable(fork))?;
        let rpc = match self.fork_link(&session.key) {
            Some((_, false)) => return Err(unsupported()),
            Some((Some(rpc), true)) => rpc,
            _ => return Err(pi_unavailable(fork)),
        };
        let line = format!("{FORK_COMMAND} {} {}", fork.fork_id, flight.attempt);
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
            if started.elapsed() > limit {
                tracing::warn!(target: "runner", fork = %fork.fork_id,
                    "a fork's question took too long; its request is stopped");
                stop(&rpc, fork, flight.attempt).await;
                return Ok(ForkReply::failed(RunUsage::new()));
            }
            tokio::time::sleep(ANSWER_POLL).await;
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
                stop(&rpc, fork, record.attempt).await;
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
            stop(&rpc, fork, flight.attempt).await;
        }
    }

    /// Nothing of a Pi fork is kept on the host.
    async fn end(&self, _runner: &Runner, _fork: &ForkRecord) -> bool {
        true
    }
}

/// Tell the extension to stop attempt `attempt` of `fork`.
async fn stop(rpc: &crate::pi_hosted::rpc::PiRpc, fork: &ForkRecord, attempt: u64) {
    let line = format!("{STOP_COMMAND} {} {attempt}", fork.fork_id);
    if let Err(error) = rpc.command(&line).await {
        tracing::warn!(target: "runner", fork = %fork.fork_id, attempt, %error,
            "a fork's request couldn't be stopped");
    }
}

/// Pi's four counts of a request's usage, `(input, cache read, cache write, output)`, as
/// Pi's journal reader takes them: all four or none, and all zero is Pi's way of saying
/// the provider reported none.
fn counts(message: &Value) -> Option<(u64, u64, u64, u64)> {
    let usage = &message["usage"];
    let input = usage["input"].as_u64()?;
    let read = usage["cacheRead"].as_u64()?;
    let write = usage["cacheWrite"].as_u64()?;
    let output = usage["output"].as_u64()?;
    (input != 0 || read != 0 || write != 0 || output != 0).then_some((input, read, write, output))
}

/// The `(five-minute, one-hour)` split of a request's `write` cache-write tokens. Pi's
/// usage names only the one-hour part, `cacheWrite1h`, a subset of `cacheWrite` (the
/// sign-in plugin sets it from the provider's reply, as Pi's own Anthropic provider does);
/// the rest was written for five minutes. Without it, or with one larger than the total,
/// the total alone is billed.
fn cache_write_split(message: &Value, write: u64) -> Option<(u64, u64)> {
    let hour = message["usage"]["cacheWrite1h"].as_u64()?;
    Some((write.checked_sub(hour)?, hour))
}

/// What Pi's `AssistantMessage` `message` came to. `stop` ends the turn, `length` is cut
/// at the output limit, `toolUse` or any tool call asks for a tool (its text is the
/// text before the first call), and `error`, `aborted` or anything else failed.
pub(crate) fn message_reply(message: &Value, provider: &str, model: &str) -> ForkReply {
    let stop = message["stopReason"].as_str().unwrap_or_default();
    let failed = !matches!(stop, "stop" | "length" | "toolUse");
    let counts = counts(message);
    let mut usage = RunUsage::new();
    if !failed || counts.is_some() {
        let mut step = StepUsage::unreported();
        if let Some((input, read, write, output)) = counts {
            step.input_tokens = Some(input);
            step.cached_input_tokens = Some(read);
            step.cache_write_tokens = Some(write);
            step.output_tokens = Some(output);
        }
        usage.record_step(provider, model, None, step);
    }
    if failed {
        return ForkReply::failed(usage);
    }
    let content: &[Value] = message["content"].as_array().map_or(&[], Vec::as_slice);
    let tool = content.iter().position(|item| item["type"] == "toolCall");
    let text: String = content
        .iter()
        .take(tool.unwrap_or(usize::MAX))
        .filter(|item| item["type"] == "text")
        .filter_map(|item| item["text"].as_str())
        .collect();
    let finish = if tool.is_some() || stop == "toolUse" {
        ReplyFinish::ToolCall
    } else if stop == "length" {
        ReplyFinish::MaxTokens
    } else {
        ReplyFinish::EndTurn
    };
    ForkReply {
        text,
        finish,
        usage,
        messages: Vec::new(),
        payer: None,
    }
}

/// The payer row of a fork's model request whose answer is `message`, under the fork's
/// own session: `fork_answer`, row-less, with the usage the answer reports for its model.
/// It bills as the head's own request would, by the head's newest payer row: on the
/// account routing admitted for the attempt, when it admitted one, or else the account
/// that row names. `billed` is that row.
fn payer_row(
    fork: &ForkRecord,
    run_id: &str,
    message: &Value,
    provider: &str,
    model: &str,
    account: Option<String>,
    billed: crate::payer::store::Billed,
) -> Row {
    let stop = message["stopReason"].as_str().unwrap_or_default();
    let outcome = match stop {
        "stop" | "length" | "toolUse" => crate::payer::report::names::COMPLETED,
        "aborted" => crate::payer::report::names::CUT,
        _ => crate::payer::report::names::FAILED,
    };
    let usage_by_model = counts(message).map(|(input, read, write, output)| {
        let (five, hour) = cache_write_split(message, write).unzip();
        vec![ModelUsage {
            model_used: model.to_owned(),
            usage: Usage {
                input: Some(input),
                output: Some(output),
                cache_read: Some(read),
                cache_write: Some(write),
                cache_write_5m: five,
                cache_write_1h: hour,
                ..Usage::default()
            },
        }]
    });
    let report = Report {
        attempt_id: run_id.to_owned(),
        request_kind: kinds::FORK_ANSWER.to_owned(),
        credential_id: billed.auth_selection,
        account_id: account.or(billed.account_ref),
        provider: provider.to_owned(),
        model: model.to_owned(),
        provider_request_id: None,
        provider_response_id: message["responseId"]
            .as_str()
            .filter(|id| !id.is_empty())
            .map(str::to_owned),
        user_message_id: None,
        status: None,
        outcome: outcome.to_owned(),
        usage: None,
        usage_by_model,
        attempt: 1,
        charge_basis: billed.charge_basis,
        cache: None,
    };
    Row::row_less(&report, "pi", &fork.child, kinds::FORK_ANSWER)
}

impl Runner {
    /// The Pi host's forks.
    fn pi_forks(&self) -> Option<&Arc<Forks>> {
        self.fork_host(crate::pi_head::HARNESS)
            .map(|host| host.forks())
    }

    /// The fork's earlier questions and answers, oldest first, as the extension is told
    /// them: the asks its branch lists, each with its stored answer.
    fn pi_fork_branch(&self, fork: &ForkRecord) -> Vec<Value> {
        let asks: std::collections::HashMap<String, AskRecord> = self
            .store
            .read(&fork.session_ref, |tx| tx.fork_asks(&fork.fork_id))
            .unwrap_or_default()
            .into_iter()
            .collect();
        fork.branch
            .iter()
            .filter_map(|ask_id| {
                let ask = asks.get(ask_id)?;
                let answer = ask.answer.as_ref()?;
                Some(json!({"question": ask.question, "answer": answer.answer}))
            })
            .collect()
    }

    /// The attempt `value` names (`fork_id`, `attempt`), when a fork of session
    /// `reference` is asking it now.
    fn pi_fork_flight(&self, reference: &str, value: &Value) -> Option<Arc<Flight>> {
        let fork_id = value["fork_id"].as_str()?;
        let attempt = value["attempt"].as_u64()?;
        self.pi_forks()?
            .flying(fork_id)
            .filter(|flight| flight.session_ref == reference && flight.attempt == attempt)
    }

    /// The checks an attempt passes once, before the extension makes its model request:
    /// the head still holds the message the fork was prepared at, and routing admits the
    /// head's account for it. A failure is the attempt's refusal.
    async fn pi_fork_admit(&self, flight: &Flight) -> Result<(), Refusal> {
        flight
            .gate
            .get_or_init(|| async {
                let checked = if self.fork_base_stands(flight) {
                    self.fork_admit(flight).await
                } else {
                    Err(base_unavailable("the head no longer holds the fork's base"))
                };
                if let Err(refusal) = &checked {
                    flight.refuse(refusal.clone());
                }
                checked
            })
            .await
            .clone()
    }

    /// `/pi/fork/take {fork_id, attempt}` from session `reference`'s extension: the
    /// attempt's question and what its request is built from, or why it isn't asked.
    pub(crate) async fn pi_fork_take(&self, reference: &str, value: &Value) -> Value {
        let Some(flight) = self.pi_fork_flight(reference, value) else {
            tracing::info!(target: "runner", session = %reference, fork = %value["fork_id"],
                attempt = %value["attempt"], "a fork's question was taken after the module stopped waiting for it");
            return refused(NOT_WAITING, "the module no longer waits for this attempt");
        };
        match self.pi_fork_admit(&flight).await {
            Ok(()) => flight.step.clone(),
            Err(refusal) => refused(&refusal.code, &refusal.message),
        }
    }

    /// `/pi/fork/answer` from session `reference`'s extension: the attempt's model answer
    /// (Pi's `AssistantMessage`), or why it made none. An answer for an attempt the module
    /// no longer waits for, or one that never passed its checks, is dropped.
    pub(crate) fn pi_fork_answer(&self, reference: &str, value: &Value) -> Value {
        let flight = self
            .pi_fork_flight(reference, value)
            .filter(|flight| matches!(flight.gate.get(), Some(Ok(()))));
        let Some(flight) = flight else {
            tracing::info!(target: "runner", session = %reference, fork = %value["fork_id"],
                attempt = %value["attempt"], "a fork's answer came for an attempt no longer waited for; dropped");
            return json!({});
        };
        if let Some(refusal) = value.get("refused") {
            let code = refusal["code"]
                .as_str()
                .filter(|code| {
                    !code.is_empty()
                        && code.len() <= 64
                        && code.bytes().all(|b| b.is_ascii_lowercase() || b == b'_')
                })
                .unwrap_or("fork_step_refused");
            let message: String = refusal["message"]
                .as_str()
                .unwrap_or_default()
                .chars()
                .take(300)
                .collect();
            tracing::info!(target: "runner", fork = %flight.fork_id, %code, %message,
                "the extension couldn't make a fork's model request");
            flight.refuse(Refusal::new(code, &message, None));
            return json!({});
        }
        let message = &value["message"];
        let Ok(Some(fork)) = self.store.read(&flight.session_ref, |tx| {
            tx.fork::<ForkRecord>(&flight.fork_id)
        }) else {
            return json!({});
        };
        let provider = message["provider"]
            .as_str()
            .filter(|text| !text.is_empty())
            .or_else(|| fork.model["providerID"].as_str())
            .unwrap_or_default()
            .to_owned();
        let model = message["model"]
            .as_str()
            .filter(|text| !text.is_empty())
            .or_else(|| fork.model["id"].as_str())
            .unwrap_or_default()
            .to_owned();
        let mut reply = message_reply(message, &provider, &model);
        if reply.finish == ReplyFinish::ModelError {
            let error: String = message["errorMessage"]
                .as_str()
                .unwrap_or_default()
                .chars()
                .take(300)
                .collect();
            tracing::warn!(target: "runner", fork = %flight.fork_id, attempt = flight.attempt,
                stop = %message["stopReason"], %error, "a fork's model request failed");
        }
        reply.payer = self.pi_fork_payer(&fork, &flight, message, &provider, &model);
        if !flight.answer(reply) {
            tracing::info!(target: "runner", fork = %flight.fork_id, attempt = flight.attempt,
                "a second answer came for a fork's attempt; dropped");
        }
        json!({})
    }

    /// The payer row of the attempt's request, when the payer store is open and the head
    /// has a payer row to bill it like.
    fn pi_fork_payer(
        &self,
        fork: &ForkRecord,
        flight: &Flight,
        message: &Value,
        provider: &str,
        model: &str,
    ) -> Option<Row> {
        let payer = self.payer()?;
        // Declared before its first row, should the prepare's declaration have failed.
        payer.observe_fork(fork);
        let account = flight
            .admitted()
            .map(|admitted| admitted.account.account_id);
        let Some(billed) = payer.head_billing("pi", &fork.head, account.as_deref()) else {
            if self
                .pi_forks()
                .is_some_and(|forks| forks.first_unbilled(&fork.fork_id))
            {
                tracing::warn!(target: "payer", fork = %fork.fork_id, head = %fork.head,
                    "a fork's answer has no payer row: its head has none on its account to bill it like");
            }
            return None;
        };
        Some(payer_row(
            fork,
            &flight.run_id,
            message,
            provider,
            model,
            account,
            billed,
        ))
    }

    /// A `/pi/routing` call of session `reference` naming fork session `fork_session`. An
    /// account question is answered from the fork's own admission: the head's account
    /// frozen at its preparation, or the refusal. A report is not the head's: a billing
    /// report is logged and dropped (the module bills the fork's answer itself), and any
    /// other report is dropped too.
    pub(crate) async fn pi_fork_routing(
        &self,
        reference: &str,
        fork_session: &str,
        value: &Value,
    ) -> Value {
        if value["op"] != "account_for" {
            if let crate::payer::report::Read::Billing(report) =
                crate::payer::report::Report::read(&value["report"])
            {
                tracing::info!(target: "payer", session = %reference, %fork_session,
                    attempt_id = %report.attempt_id,
                    "a billing report for a fork's session was dropped: the fork's answer is billed by the module");
            }
            return json!({"choice": null});
        }
        let flight = self
            .pi_forks()
            .and_then(|forks| forks.flight(fork_session))
            .filter(|flight| flight.session_ref == reference);
        let Some(flight) = flight else {
            return json!({"choice": null, "refused": {
                "code": cortexkit_role_llm_runner::errors::provider_codes::ACCOUNT_SELECTION_REFUSED,
                "routing_code": NOT_WAITING,
            }});
        };
        match self.pi_fork_admit(&flight).await {
            Ok(()) => json!({"choice": flight.choice()}),
            Err(refusal) => {
                let routing_code = refusal
                    .detail
                    .as_ref()
                    .and_then(|detail| detail["routing_code"].as_str())
                    .map(str::to_owned);
                let code = match &routing_code {
                    Some(code) => crate::routing::run_error_code(code),
                    None => {
                        cortexkit_role_llm_runner::errors::provider_codes::ACCOUNT_SELECTION_REFUSED
                    }
                };
                json!({"choice": null, "refused": {
                    "code": code,
                    "routing_code": routing_code.unwrap_or(refusal.code),
                }})
            }
        }
    }
}

#[cfg(test)]
mod tests;
