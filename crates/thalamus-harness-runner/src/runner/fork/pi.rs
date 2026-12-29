use super::*;
use crate::payer::report::{Row, Usage};
use cortexkit_role_llm_runner::usage::StepUsage;

/// What a Pi fork's own session id starts with. The session names the fork's model
/// request to the auth plugin and to billing; no Pi or journal ever holds it.
pub const SESSION_PREFIX: &str = "pi-fork-";

/// Whether `session` is a Pi fork's own session.
pub fn is_fork_session(session: &str) -> bool {
    session.starts_with(SESSION_PREFIX)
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

/// A Pi base sits beside its head's journal. Erasing it needs the stored path, not
/// a running Pi or an enabled Pi host.
pub fn remove_base(runner: &Runner, fork: &ForkRecord) -> bool {
    let session = match runner.session(&fork.session_ref) {
        Ok(session) => session,
        Err(_) => return false,
    };
    let Some(session) = session else { return true };
    let Some(crate::runner::store::harness_content::ContentLocator::Pi { file, .. }) =
        session.content
    else {
        return true;
    };
    // A Pi that a person runs keeps its journal where they like, and its forks' files beside
    // it. Every other journal lies in the module's data folder, unless its record is from
    // another computer.
    let outside = runner.outside_data(&file);
    if outside && session.launch.private_host_paths.is_some() {
        return true;
    }
    let Some(dir) = file.parent() else {
        return true;
    };
    let base = dir.join(format!(".thalamus-{}.json", fork.fork_id));
    let temp = dir.join(format!(".thalamus-{}.json.tmp", fork.fork_id));
    let remove = |path| match std::fs::remove_file(path) {
        Ok(()) => true,
        Err(error) if outside || error.kind() == std::io::ErrorKind::NotFound => true,
        Err(error) => {
            tracing::warn!(target: "runner", fork = %fork.fork_id, %error,
                "a Pi fork's base file couldn't be removed; cleanup will retry");
            false
        }
    };
    remove(temp) & remove(base)
}

impl Runner {
    /// Remove what forks of the Pi chat `reference` leave behind, before the chat's own
    /// files go: the request each fork keeps beside the journal, and the questions and
    /// answers. The chat's Pi has ended, so no question is being answered any more; an
    /// account still held for one is given back. False when a file couldn't be removed, and
    /// this is to be tried again.
    pub(in crate::runner) fn erase_pi_forks(
        &self,
        reference: &str,
        closed: bool,
    ) -> Result<bool, crate::Error> {
        let forks: Vec<ForkRecord> = self
            .store
            .snapshot(reference, |tx| tx.session_forks::<ForkRecord>())?
            .into_iter()
            .filter(|fork| is_fork_session(&fork.child))
            .collect();
        for fork in forks {
            if !remove_base(self, &fork) {
                return Ok(false);
            }
            let asks = self
                .store
                .snapshot(reference, |tx| tx.fork_asks::<AskRecord>(&fork.fork_id))?;
            for flight in asks.into_iter().filter_map(|(_, ask)| ask.flight) {
                if let Some((admission, module)) = &flight.admission {
                    self.fork_release(module, admission, &flight.run_id);
                }
            }
            self.write_cleanup(reference, closed, |tx| tx.remove_fork(&fork.fork_id))?;
        }
        Ok(true)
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
pub fn message_reply(message: &Value, provider: &str, model: &str) -> ForkReply {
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
pub fn payer_row(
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
            paid_credits: false,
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
        self.pi_callback_flight(reference, value).filter(|flight| {
            flight
                .tool_run
                .get()
                .is_some_and(|run| run.is_live(&flight.fork_id, &flight.run_id))
        })
    }

    fn pi_callback_flight(&self, reference: &str, value: &Value) -> Option<Arc<Flight>> {
        let fork_id = value["fork_id"].as_str()?;
        let run_id = value["run_id"].as_str()?;
        let flight = self.fork_run_flight(crate::runner::host::PI, fork_id, run_id)?;
        (flight.session_ref == reference && flight.tool_run.get().is_some()).then_some(flight)
    }

    /// The checks an attempt passes once, before the extension makes its model request:
    /// the head still holds the message the fork was prepared at, and routing admits the
    /// head's account for it. A failure is the attempt's refusal.
    async fn pi_fork_admit(&self, flight: &Arc<Flight>) -> Result<(), Refusal> {
        flight
            .gate
            .get_or_init(|| async {
                let checked = if self.fork_base_stands(flight) {
                    self.fork_admit_live(flight).await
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
    pub async fn pi_fork_take(&self, reference: &str, value: &Value) -> Value {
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
        let checked = self
            .pi_fork_admit(&flight)
            .await
            .and_then(|()| self.fork_grant_legacy_step(&flight));
        match checked {
            Ok(()) if !*flight.stop.borrow() => {
                #[cfg(any(test, feature = "test-seams"))]
                if let Some(host) = self.fork_host(crate::runner::host::PI) {
                    host.forks().observe_effort_handoff(&flight.step);
                }
                flight.step.clone()
            }
            Ok(()) => refused(NOT_WAITING, "the module no longer waits for this attempt"),
            Err(refusal) => refused(&refusal.code, &refusal.message),
        }
    }

    pub fn pi_fork_may_rebuild(&self, flight: &Flight, value: &Value) -> bool {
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

    pub async fn pi_fork_step(&self, reference: &str, value: &Value) -> Value {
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

    pub fn pi_fork_report(&self, reference: &str, value: &Value) -> Value {
        let Some(flight) = self.pi_callback_flight(reference, value) else {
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
        let run = flight.tool_run.get().expect("tool flight has a tool run");
        let cut = run.is_stopped() && message["stopReason"] == "aborted";
        let recorded = if cut {
            let raw = &message["usage"];
            let count = |key: &str| raw[key].as_u64().filter(|n| *n != 0);
            let (five, hour) = count("cacheWrite")
                .and_then(|write| cache_write_split(message, write))
                .unzip();
            let row = json!({"message": message});
            let content = tools::ReplyContent::new(crate::runner::host::PI, &row, true);
            let counts = Usage {
                input: count("input"),
                cache_read: count("cacheRead"),
                cache_write: count("cacheWrite"),
                cache_write_5m: five,
                cache_write_1h: hour,
                // Pi cannot distinguish Anthropic's provisional message_start count from
                // a running output count in an aborted message.
                output: (message["api"] != "anthropic-messages")
                    .then(|| count("output"))
                    .flatten(),
                ..Usage::default()
            };
            self.fork_cut_report(
                &flight,
                step,
                tools::CutStep {
                    provider,
                    model,
                    counts,
                    content,
                    reply_began: message["responseId"]
                        .as_str()
                        .is_some_and(|id| !id.is_empty()),
                    output_includes_reasoning: true,
                    request: pi_stopped_request(model, &value["stopped_request"]),
                    payer,
                },
            )
        } else {
            self.fork_step_report(
                crate::runner::host::PI,
                &flight.fork_id,
                &flight.run_id,
                step,
                provider,
                model,
                step_usage(message),
                payer,
                matches!(
                    message["stopReason"].as_str(),
                    Some("stop" | "length" | "toolUse")
                ),
            )
        };
        match recorded {
            Ok(accepted) => {
                if accepted && !run.is_stopped() {
                    *run.pi_reply.lock().unwrap() = Some((step, json!({"message": message})));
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

    pub async fn pi_fork_tool(&self, reference: &str, value: &Value) -> Value {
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
    pub fn pi_fork_answer(&self, reference: &str, value: &Value) -> Value {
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
            let refuse = || {
                flight.refuse(
                    crate::runner::catalog_trust::TrustRefusal::from_reason(code).map_or_else(
                        || Refusal::new(code, &message, None),
                        |refusal| refusal.refusal(),
                    ),
                )
            };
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
            // While stopping, this only wakes the host turn after its reports. The
            // ask still stores its own failed answer and the totals from those reports.
            run.while_reporting(|| flight.answer(reply))
                .unwrap_or(false)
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
        let choice = flight.admitted().map(|admitted| admitted.account);
        let account = choice.as_ref().map(|choice| choice.account_id.clone());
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
        let mut row = payer_row(
            fork,
            &flight.run_id,
            message,
            provider,
            model,
            account,
            billed,
        );
        row.paid_credits = row.provider_response_id.as_ref().is_some_and(|id| {
            flight
                .paid_billing_responses
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .contains(id)
        });
        if let Some(choice) = &choice {
            row.record_sign_in(choice);
        }
        Some(row)
    }

    /// A `/pi/routing` call of session `reference` naming fork session `fork_session`. An
    /// account question is answered from the fork's own admission: the head's account
    /// frozen at its preparation, or the refusal. The module bills the fork's answer
    /// itself, but only the plugin's matching billing report can mark the charge.
    pub async fn pi_fork_routing(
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
                if let Some(flight) = &flight {
                    flight.mark_admission_used();
                }
            }
            if let Some(flight) = flight {
                use crate::payer::report::{names, Read, Report};
                if let Read::Billing(report) = Report::read(&value["report"]) {
                    if report.paid_credits && report.request_kind == names::PRIMARY {
                        if let Some(id) = report.provider_response_id {
                            let mut responses = flight
                                .paid_billing_responses
                                .lock()
                                .unwrap_or_else(|p| p.into_inner());
                            if responses.len() < 64 {
                                responses.insert(id);
                            }
                        }
                    }
                }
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
            Ok(()) => flight.routing_reply(value["paid_credits"] == true),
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

fn pi_stopped_request(model: &str, value: &Value) -> Option<tools::ReplyRequest> {
    let usage = &value["previous"];
    let read = usage["cacheRead"].as_u64().unwrap_or(0);
    let previous = usage["input"]
        .as_u64()
        .unwrap_or(0)
        .saturating_add(usage["cacheWrite"].as_u64().unwrap_or(0))
        .saturating_add(read);
    let tokenizer = crate::runner::usage::stopped::Tokenizer::new(model);
    let appended = value["appended"]
        .as_array()?
        .iter()
        .fold(0u64, |total, message| {
            let row = json!({"message": message});
            total.saturating_add(
                tools::ReplyContent::new(crate::runner::host::PI, &row, false)
                    .count(&tokenizer, false)
                    .unwrap_or(0),
            )
        });
    Some(tools::ReplyRequest {
        previous,
        cache_read: read != 0,
        appended,
    })
}
