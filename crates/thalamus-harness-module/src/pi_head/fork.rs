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
//! An attempt the module stops waiting for (past [`super::ASK_LIMIT`]) is stopped with
//! `/thalamus-fork-stop <fork_id> <attempt> <run_id>` and answered `model_error`;
//! any later reply from the extension is dropped.
use super::*;
use crate::payer::report::{Row, Usage};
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
        "a fork's head Pi is unavailable");
    Refusal::transient("the head's Pi is unavailable")
}

/// A take or routing answer refusing the extension: `code` and why.
fn refused(code: &str, message: &str) -> Value {
    json!({"refused": {"code": code, "message": message}})
}

/// The refusal of an extension call about an attempt the module no longer waits for.
const NOT_WAITING: &str = "fork_not_asking";

fn matches_run(flight: &Flight, value: &Value) -> bool {
    match value.get("run_id") {
        Some(run_id) => run_id == &flight.run_id,
        // An older extension may still be loaded during a host update. It cannot
        // drive a tool-aware run, where attempt alone is not a sufficient identity.
        None => flight.tool_run.get().is_none(),
    }
}

fn message_model<'a>(message: &'a Value, model: &'a Value) -> (&'a str, &'a str) {
    let field = |key, fallback| {
        message
            .get(key)
            .and_then(Value::as_str)
            .filter(|text| !text.is_empty())
            .or_else(|| model.get(fallback).and_then(Value::as_str))
            .unwrap_or_default()
    };
    (field("provider", "providerID"), field("model", "id"))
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
            "asked_before": !fork.branch.is_empty() || runner.store.read(&fork.session_ref, |tx| {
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

/// A Pi base sits beside its head's journal. Erasing it needs the stored path, not
/// a running Pi or an enabled Pi host.
pub(super) fn remove_base(runner: &Runner, fork: &ForkRecord) -> bool {
    let session = match runner.session(&fork.session_ref) {
        Ok(session) => session,
        Err(_) => return false,
    };
    let Some(crate::runner::store::harness_content::ContentLocator::Pi { file, .. }) =
        session.and_then(|head| head.content)
    else {
        return true;
    };
    let Some(dir) = file.parent() else {
        return true;
    };
    let base = dir.join(format!(".thalamus-{}.json", fork.fork_id));
    let temp = dir.join(format!(".thalamus-{}.json.tmp", fork.fork_id));
    let remove = |path| match std::fs::remove_file(path) {
        Ok(()) => true,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => true,
        Err(error) => {
            tracing::warn!(target: "runner", fork = %fork.fork_id, %error,
                "a Pi fork's base file couldn't be removed; cleanup will retry");
            false
        }
    };
    remove(temp) & remove(base)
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
    let mut usage = RunUsage::new();
    if !failed || counts(message).is_some() {
        usage.record_step(provider, model, None, step_usage(message));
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
        effort_applied: None,
        finish,
        usage,
        messages: Vec::new(),
        payer: None,
    }
}

fn step_usage(message: &Value) -> StepUsage {
    let mut step = StepUsage::unreported();
    if let Some((input, read, write, output)) = counts(message) {
        step.input_tokens = Some(input);
        step.cached_input_tokens = Some(read);
        step.cache_write_tokens = Some(write);
        step.output_tokens = Some(output);
    }
    step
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
    let usage = counts(message).map(|(input, read, write, output)| {
        let (five, hour) = cache_write_split(message, write).unzip();
        Usage {
            input: Some(input),
            output: Some(output),
            cache_read: Some(read),
            cache_write: Some(write),
            cache_write_5m: five,
            cache_write_1h: hour,
            ..Usage::default()
        }
    });
    fork_answer_row(
        fork,
        ForkBill {
            harness: "pi",
            run_id,
            provider,
            model,
            credential_id: billed.auth_selection,
            account_id: account.or(billed.account_ref),
            charge_basis: billed.charge_basis,
            outcome,
            provider_request_id: None,
            provider_response_id: message["responseId"]
                .as_str()
                .filter(|id| !id.is_empty())
                .map(str::to_owned),
            usage,
        },
    )
}

impl Runner {
    #[cfg(windows)]
    fn pi_fork_private_folder(&self, reference: &str, fork_id: &str) -> bool {
        use crate::runner::store::harness_content::ContentLocator;
        use std::{io::ErrorKind, os::windows::fs::MetadataExt};

        const REPARSE_POINT: u32 = 0x0400;
        let Ok(Some(ContentLocator::Pi { file, .. })) = self.recorded_content_locator(reference)
        else {
            return false;
        };
        let Some(dir) = file.parent() else {
            return false;
        };
        if !dir
            .symlink_metadata()
            .is_ok_and(|stat| stat.is_dir() && stat.file_attributes() & REPARSE_POINT == 0)
            || broca_owner_only::validate_inheritable_directory(dir).is_err()
        {
            return false;
        }
        match dir
            .join(format!(".thalamus-{fork_id}.json"))
            .symlink_metadata()
        {
            Ok(stat) => stat.is_file() && stat.file_attributes() & REPARSE_POINT == 0,
            Err(error) => error.kind() == ErrorKind::NotFound,
        }
    }

    /// The Pi host's forks.
    fn pi_forks(&self) -> Option<&Arc<Forks>> {
        self.fork_host(crate::runner::host::PI)
            .map(|host| host.forks())
    }

    pub(crate) fn pi_fork_in_flight(&self, reference: &str) -> bool {
        self.pi_forks()
            .is_some_and(|forks| forks.has_flight_on(reference))
    }

    /// The attempt `value` names (`fork_id`, `attempt`), when a fork of session
    /// `reference` is asking it now.
    fn pi_fork_flight(&self, reference: &str, value: &Value) -> Option<Arc<Flight>> {
        let fork_id = value["fork_id"].as_str()?;
        let attempt = value["attempt"].as_u64()?;
        self.pi_forks()?.flying(fork_id).filter(|flight| {
            flight.session_ref == reference
                && flight.attempt == attempt
                && matches_run(flight, value)
        })
    }

    fn pi_tool_flight(&self, reference: &str, value: &Value) -> Option<Arc<Flight>> {
        let fork_id = value["fork_id"].as_str()?;
        let run_id = value["run_id"].as_str()?;
        let flight = self.fork_run_flight(crate::runner::host::PI, fork_id, run_id)?;
        let run = flight.tool_run.get()?;
        (flight.session_ref == reference && run.is_live(fork_id, run_id)).then_some(flight)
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
        if *flight.stop.borrow() {
            return refused(NOT_WAITING, "the module no longer waits for this attempt");
        }
        #[cfg(windows)]
        if !self.pi_fork_private_folder(reference, &flight.fork_id) {
            let refusal = base_unavailable("the Pi session folder or fork base is not private");
            flight.refuse(refusal.clone());
            return refused(&refusal.code, &refusal.message);
        }
        if value["fork_base"] == true {
            if !self.pi_fork_may_rebuild(&flight, value)
                || flight
                    .tool_run
                    .get()
                    .is_some_and(|run| !run.is_live(&flight.fork_id, &flight.run_id))
            {
                return json!({"managed": true, "refused": "fork_base_unavailable"});
            }
            return self
                .fork_base(&flight, flight.step["model"]["id"].as_str())
                .await;
        }
        if let Some(run) = flight.tool_run.get() {
            if !run.is_live(&flight.fork_id, &flight.run_id) {
                return refused(NOT_WAITING, "the module no longer waits for this run");
            }
            let mut take = flight.step.clone();
            take["fork_tools"] = json!(true);
            take["tool_calls"] = json!(run.policy.allowed_tools.is_some());
            take["tool_wait_ms"] =
                json!(self.pi_forks().map(|forks| forks.ask_limit().as_millis()));
            if let Some(framing) = &run.policy.framing {
                take["framing"] = json!(framing);
            }
            return take;
        }
        match self.pi_fork_admit(&flight).await {
            Ok(()) if !*flight.stop.borrow() => {
                #[cfg(test)]
                if let Some(host) = self.fork_host(crate::runner::host::PI) {
                    host.forks().observe_effort_handoff(&flight.step);
                }
                flight.step.clone()
            }
            Ok(()) => refused(NOT_WAITING, "the module no longer waits for this attempt"),
            Err(refusal) => refused(&refusal.code, &refusal.message),
        }
    }

    fn pi_fork_may_rebuild(&self, flight: &Flight, value: &Value) -> bool {
        if flight.step["asked_before"] == false {
            return true;
        }
        // Only Unix can make the absence of the staging name durable before send.
        if cfg!(windows)
            || flight.step["branch"]
                .as_array()
                .is_none_or(|branch| !branch.is_empty())
        {
            return false;
        }
        let Some(interrupted) = value["interrupted_base_run_id"].as_str().filter(|id| {
            id.strip_prefix("fork_run_").is_some_and(|nonce| {
                nonce.len() == 32
                    && nonce
                        .bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            })
        }) else {
            return false;
        };
        // The extension only supplies a run stamped in a private stage that preceded
        // publication, with the final base absent. Check it belongs to this fork.
        self.store
            .read(&flight.session_ref, |tx| {
                tx.fork_asks::<AskRecord>(&flight.fork_id)
            })
            .is_ok_and(|asks| {
                asks.iter().any(|(_, ask)| {
                    ask.run_id.as_deref() == Some(interrupted)
                        && ask
                            .answer
                            .as_ref()
                            .is_some_and(|answer| answer.finish == ForkFinish::ModelError)
                })
            })
    }

    pub(crate) async fn pi_fork_step(&self, reference: &str, value: &Value) -> Value {
        let Some(flight) = self.pi_tool_flight(reference, value) else {
            return json!({"refused": NOT_WAITING});
        };
        let harness = crate::runner::host::PI;
        let grant = self
            .fork_step_for(harness, &flight.fork_id, &flight.run_id)
            .await;
        if grant["step"] == 1 {
            // Match the kept request's generation, never the current head's tool names.
            self.fork_tool_base(
                harness,
                &flight.fork_id,
                &flight.run_id,
                value["generation"].as_u64(),
            );
        }
        grant
    }

    pub(crate) fn pi_fork_report(&self, reference: &str, value: &Value) -> Value {
        let Some(flight) = self.pi_tool_flight(reference, value) else {
            return json!({"accepted": false});
        };
        let message = &value["message"];
        let Some(step) = value["step"]
            .as_u64()
            .filter(|_| message["role"] == "assistant")
        else {
            return json!({"accepted": false});
        };
        let Ok(Some(fork)) = self
            .store
            .read(reference, |tx| tx.fork::<ForkRecord>(&flight.fork_id))
        else {
            return json!({"accepted": false});
        };
        let (provider, model) = message_model(message, &fork.model);
        let payer = self.pi_fork_payer(&fork, &flight, message, provider, model);
        let recorded = self.fork_step_report(
            crate::runner::host::PI,
            &flight.fork_id,
            &flight.run_id,
            step,
            provider,
            model,
            step_usage(message),
            payer,
        );
        match recorded {
            Ok(accepted) => {
                if accepted {
                    if let Some(run) = flight.tool_run.get() {
                        *run.pi_reply.lock().unwrap() = Some((step, json!({"message": message})));
                    }
                }
                json!({"accepted": accepted})
            }
            Err(error) => {
                tracing::warn!(target: "runner", fork = %flight.fork_id, step, code = %error.code,
                    "could not record a Pi fork reply");
                json!({"accepted": false})
            }
        }
    }

    pub(crate) async fn pi_fork_tool(&self, reference: &str, value: &Value) -> Value {
        let Some(flight) = self.pi_tool_flight(reference, value) else {
            return json!({"outcome": "cancelled"});
        };
        let step = value["step"].as_u64().unwrap_or_default();
        let call_id = value["tool_call_id"].as_str().unwrap_or_default();
        // Pi's out-of-process fork replies don't have journal entry IDs, so the step's
        // message id is the fork's run id and the model step's number within that run
        // (`<run>/<step>`). It names one reply within the fork, even when the model reuses
        // a tool call id.
        let position = flight.tool_run.get().and_then(|run| {
            let reply = run.pi_reply.lock().unwrap();
            let (_, row) = reply
                .as_ref()
                .filter(|(reported_step, _)| *reported_step == step)?;
            store::entry_codec::pi_delivery::tool_position(
                &format!("{}/{}", flight.run_id, step),
                call_id,
                row,
            )
        });
        let outcome = self
            .fork_tool_execute(
                crate::runner::host::PI,
                &flight.fork_id,
                &flight.run_id,
                step,
                value["name"].as_str().unwrap_or_default(),
                call_id,
                value["arguments"].clone(),
                position,
            )
            .await;
        json!(outcome)
    }

    /// `/pi/fork/answer` from session `reference`'s extension: the attempt's model answer
    /// (Pi's `AssistantMessage`), or why it made none. An answer for an attempt the module
    /// no longer waits for, or one that never passed its checks, is dropped.
    pub(crate) fn pi_fork_answer(&self, reference: &str, value: &Value) -> Value {
        let flight = self.pi_fork_flight(reference, value).filter(|flight| {
            matches!(flight.gate.get(), Some(Ok(())))
                || (flight.tool_run.get().is_some() && value.get("refused").is_some())
        });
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
            tracing::info!(target: "runner", fork = %flight.fork_id, %code, refusal_message = %message,
                "the extension couldn't make a fork's model request");
            let refuse = || flight.refuse(Refusal::new(code, &message, None));
            if let Some(run) = flight.tool_run.get() {
                run.while_live(refuse);
            } else {
                refuse();
            }
            return json!({});
        }
        let message = &value["message"];
        let Ok(Some(fork)) = self.store.read(&flight.session_ref, |tx| {
            tx.fork::<ForkRecord>(&flight.fork_id)
        }) else {
            return json!({});
        };
        let (provider, model) = message_model(message, &fork.model);
        let mut reply = message_reply(message, provider, model);
        reply.effort_applied = effort::confirmed(
            effort::level(&flight.step["effort"]),
            effort::level(&value["effort_applied"]),
        );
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
        let answered = if let Some(run) = flight.tool_run.get() {
            run.while_live(|| flight.answer(reply)).unwrap_or(false)
        } else {
            reply.payer = self.pi_fork_payer(&fork, &flight, message, provider, model);
            flight.answer(reply)
        };
        if !answered {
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
        let flight = self
            .pi_forks()
            .and_then(|forks| forks.flight(fork_session))
            .filter(|flight| flight.session_ref == reference && matches_run(flight, value));
        if value["op"] == "unused" {
            if let Some(flight) = flight {
                self.fork_routing_unused(&flight, value);
            }
            return json!({});
        }
        if value["op"] != "account_for" {
            if value["op"] == "report" && value["report"]["outcome"] == "served" {
                if let Some(flight) = flight {
                    flight.mark_admission_used();
                }
            }
            if let crate::payer::report::Read::Billing(report) =
                crate::payer::report::Report::read(&value["report"])
            {
                tracing::info!(target: "payer", session = %reference, %fork_session,
                    attempt_id = %report.attempt_id,
                    "a billing report for a fork's session was dropped: the fork's answer is billed by the module");
            }
            return json!({"choice": null});
        }
        let flight = flight.filter(|flight| {
            flight.tool_run.get().is_none_or(|run| {
                run.is_live(&flight.fork_id, &flight.run_id) && flight.steps() > 0
            })
        });
        let Some(flight) = flight else {
            return json!({"choice": null, "refused": {
                "code": cortexkit_role_llm_runner::errors::provider_codes::ACCOUNT_SELECTION_REFUSED,
                "routing_code": NOT_WAITING,
            }});
        };
        match self.pi_fork_admit(&flight).await {
            Ok(()) => flight.routing_reply(),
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
