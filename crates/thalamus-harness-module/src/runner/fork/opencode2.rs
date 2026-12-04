//! OpenCode 2 forks open an empty child on the parent's server. A question is
//! posted there, and its answer comes from the child's stored rows (`runner::fork`).
use super::*;
use crate::opencode2::Opencode2Host;

/// How often an ask looks whether the fork's session finished its turn.
const ASK_POLL: std::time::Duration = std::time::Duration::from_millis(100);

/// How long an ask waits for the fork's session to start its turn before it takes the
/// turn as never started.
const START_LIMIT: std::time::Duration = std::time::Duration::from_secs(10);

/// How long a question waits for the fork's folder to report a loaded plugin version
/// (only when a plugin loader is configured) before it is refused as transient.
const LOADER_LIMIT: std::time::Duration = std::time::Duration::from_secs(15);

#[async_trait::async_trait]
impl ForkHost for Opencode2Host {
    fn forks(&self) -> &Arc<Forks> {
        Opencode2Host::forks(self)
    }

    fn fork_session(&self, id: &str) -> String {
        format!("ses_fork{id}")
    }

    /// The question is a message of its own in the child session.
    fn question_entry(&self, _ask_id: &str) -> String {
        crate::runner::store::entry_codec::opencode2_protocol::message_id()
    }

    async fn session_model(&self, session: &SessionRecord, head: &str) -> Option<Value> {
        let server = self.server_for_content(session.content.as_ref()).ok()?;
        Opencode2Host::session_model(server, head).await
    }

    async fn served_base(
        &self,
        runner: &Runner,
        session: &SessionRecord,
        at: &str,
    ) -> Result<(), Refusal> {
        served_through(runner, session, at).await
    }

    async fn effort_change(
        &self,
        runner: &Runner,
        fork: &ForkRecord,
        hint: effort::Hint,
    ) -> Option<effort::Change> {
        let session = runner.session(&fork.session_ref).ok()??;
        let mid = runner
            .store
            .read(&fork.session_ref, |tx| {
                tx.fork_request_mid(&session.lineage, &fork.at)
            })
            .ok()??;
        let server = self.server_for_content(session.content.as_ref()).ok()?;
        let client = server.fork_client().await.ok()?;
        let request = client.message(&fork.head, &mid).await.ok()??;
        let models = client.models(&session.launch.project_root).await.ok()?;
        choose_effort(self.forks(), &fork.model, &request, &models, hint)
    }

    /// Declare the child session for billing, then create it. Astrocyte reads the shared
    /// server's store only for the sessions the billing roots file declares, so the child
    /// is declared, through its fork's record, before it exists: every model call it makes
    /// is billed. A child that couldn't be created has its record and declaration dropped
    /// again by the caller; no question was ever posted to it, so it holds no spend.
    async fn prepare(
        &self,
        runner: &Runner,
        session: &SessionRecord,
        record: &ForkRecord,
    ) -> Result<(), Refusal> {
        if let Err(error) = runner.publish_billing(None) {
            tracing::warn!(target: "runner", session = %record.session_ref, %error,
                "a fork's session couldn't be declared for billing; no fork is prepared");
            return Err(Refusal::transient(
                "the fork's session couldn't be declared for billing",
            ));
        }
        let server = self
            .server_for_content(session.content.as_ref())
            .map_err(Refusal::from)?;
        if let Err(error) = server
            .create_fork_child(
                &session.launch.project_root,
                &record.child,
                record.model.clone(),
            )
            .await
        {
            tracing::warn!(target: "runner", session = %record.session_ref, %error,
                "a fork's session couldn't be created on the OpenCode 2 server");
            return Err(Refusal::transient("the fork's session couldn't be created"));
        }
        Ok(())
    }

    fn flight(
        &self,
        runner: &Runner,
        fork: &ForkRecord,
        ask_id: &str,
        _question: &str,
        record: &FlightRecord,
    ) -> Arc<Flight> {
        runner.fork_flight(fork, ask_id, record)
    }

    /// Post the question in the fork's session and wait for its turn to end, answering
    /// what it came to, or the refusal of its model request.
    async fn turn(
        &self,
        runner: &Runner,
        fork: &ForkRecord,
        flight: &Arc<Flight>,
        question: &str,
    ) -> Result<ForkReply, Refusal> {
        let question_mid = flight.step["question"].as_str().unwrap_or_default();
        let server = self.server_for_fork(runner, fork)?;
        let client = server
            .fork_client()
            .await
            .map_err(|error| server_unavailable(fork, &error))?;
        server
            .loader_ready_within(&client, &fork.child, LOADER_LIMIT)
            .await
            .map_err(|error| server_unavailable(fork, &json!({"message":error})))?;
        // OpenCode takes a prompt's model from the session, not its input body. Select
        // the fork child's variant before each ask, including restoring the head's
        // variant after an earlier lowered question. The head itself is never switched.
        let model = flight
            .effort_change
            .as_ref()
            .map_or(&fork.model, |change| &change.model);
        client
            .switch_model(&fork.child, model.clone())
            .await
            .map_err(|error| server_unavailable(fork, &json!({"message":error.to_string()})))?;
        let mut delivery = json!({"fork_id": fork.fork_id});
        if flight.tool_run.get().is_some() {
            delivery["run_id"] = json!(flight.run_id);
        }
        let body = json!({
            "id": question_mid,
            "text": question,
            // The plugin passes a prompt marked as the runner's own straight on, without
            // the session's pre-user hooks: a fork's question is not the person's typing.
            "metadata": {crate::runner::store::entry_codec::opencode2::DELIVERY_KEY: delivery},
            "delivery": "queue",
        });
        if flight.effort_change.is_some() {
            flight.effort_prompt_sent();
        }
        if let Err(error) = client.prompt(&fork.child, body).await {
            tracing::warn!(target: "runner", fork = %fork.fork_id, %error,
                "a fork's question had no answer from the OpenCode 2 server");
        }
        fork_wait(runner, &client, fork, flight, question_mid).await
    }

    async fn interrupt(&self, runner: &Runner, fork: &ForkRecord) {
        let Some(flight) = self.forks().flying(&fork.fork_id) else {
            return;
        };
        if flight.tool_run.get().is_none() {
            return;
        }
        let Ok(server) = self.server_for_fork(runner, fork) else {
            return;
        };
        if let Some(client) = server.running_client().await {
            let _ = client.interrupt(&fork.child).await;
            if let Ok(rows) =
                fork_rows_after(&client, &fork.child, question_of(&flight), true).await
            {
                if let Err(error) = report_steps(runner, &flight, &rows, true) {
                    tracing::warn!(target: "runner", fork = %fork.fork_id, code = %error.code,
                        "could not save the interrupted OpenCode 2 fork's usage");
                }
                runner.fork_payer_rows(fork, &rows);
            }
        }
    }

    /// The attempt's turn runs on the shared server, which its holder kept across the
    /// restart and this instance reaches through that holder like every other host call:
    /// the attempt is flown again in this process (so the plugin's model request for it,
    /// if it hasn't made one yet, is answered) and its turn's end is awaited. A turn that
    /// never started, or a server that ended, answers `model_error` from what was stored,
    /// as a live ask does.
    async fn resume(
        &self,
        runner: &Runner,
        fork: &ForkRecord,
        ask_id: &str,
        _ask: &AskRecord,
        record: &FlightRecord,
        claim: &mut state::Claim,
    ) -> Result<(Arc<Flight>, Result<ForkReply, Refusal>), Refusal> {
        let server = self.server_for_fork(runner, fork)?;
        let client = server
            .fork_client()
            .await
            .map_err(|error| server_unavailable(fork, &error))?;
        let flight = runner.fork_flight(fork, ask_id, record);
        claim.fly(flight.clone());
        tracing::info!(target: "runner", fork = %fork.fork_id, ask = %ask_id,
            "a fork's question in flight at restart carries on");
        let outcome = fork_wait(runner, &client, fork, &flight, &record.question_mid).await;
        Ok((flight, outcome))
    }

    /// Delete the child session from the shared server, once Astrocyte's read watermark
    /// covers its declaration as done ([`Runner::billing_permits_fork_delete`]), never on
    /// a timer of its own: its rows hold the fork's model calls, which are billed. After
    /// a failed delete the child waits out its backoff; a server that isn't running isn't
    /// started for this.
    async fn end(&self, runner: &Runner, fork: &ForkRecord) -> bool {
        let forks = Opencode2Host::forks(self);
        let now = forks.now_ms();
        if !forks.delete_due(&fork.fork_id, now) {
            return false;
        }
        if !matches!(
            runner.billing_permits_fork_delete(&fork.fork_id).await,
            Ok(true)
        ) {
            return false;
        }
        let Ok(server) = self.server_for_fork(runner, fork) else {
            return false;
        };
        let Some(client) = server.running_client().await else {
            return false;
        };
        match delete_child(forks, &client, &fork.child).await {
            Ok(()) => {
                if let Some(failures) = forks.delete_done(&fork.fork_id) {
                    tracing::info!(target: "runner", fork = %fork.fork_id, failures,
                        "a finished fork's session was deleted after failed attempts");
                }
                tracing::info!(target: "runner", fork = %fork.fork_id, child = %fork.child,
                    "a finished fork's session was deleted after Astrocyte read it");
                true
            }
            Err(reason) => {
                // Logged once per reason: the pass runs every second, the backoff
                // decides when the next attempt is.
                if forks.delete_failed(&fork.fork_id, now, &reason) {
                    tracing::warn!(target: "runner", fork = %fork.fork_id,
                        child = %fork.child, %reason,
                        "a finished fork's session couldn't be deleted; it is tried \
                         again, waiting twice as long each time, up to five minutes");
                }
                false
            }
        }
    }
}

fn choose_effort(
    forks: &Forks,
    frozen_model: &Value,
    request: &Value,
    models: &[Value],
    hint: effort::Hint,
) -> Option<effort::Change> {
    if request["type"] != "assistant" {
        return None;
    }
    let model = &request["model"];
    if model["providerID"] != frozen_model["providerID"] || model["id"] != frozen_model["id"] {
        return None;
    }
    let entry = forks
        .effort_models(crate::runner::host::OPENCODE2)
        .into_iter()
        .find(|entry| model["providerID"] == entry.provider && model["id"] == entry.model)?;
    let previous = model["variant"].as_str()?;
    let lowered = effort::lower(hint.effort, previous)?;
    // On Anthropic's effort variants OpenCode 2.3.0 selects adaptive thinking. A head
    // with another variant is not evidence of adaptive thinking and cannot be lowered.
    if entry.requires_adaptive && !["low", "medium", "high", "xhigh", "max"].contains(&previous) {
        return None;
    }
    let lowered_value = serde_json::to_value(lowered).ok()?;
    let offered = models.iter().find(|offered| {
        offered["providerID"] == model["providerID"] && offered["id"] == model["id"]
    })?;
    let variant = offered["variants"]
        .as_array()?
        .iter()
        .find(|variant| variant["id"] == lowered_value)?;
    let mut model = model.clone();
    model["variant"] = variant["id"].clone();
    Some(effort::Change {
        effort: lowered,
        previous: previous.to_owned(),
        model,
    })
}

#[cfg(test)]
mod effort_tests;

fn question_of(flight: &Flight) -> &str {
    flight.step["question"].as_str().unwrap_or_default()
}

fn assistant_rows(rows: &[Value]) -> impl Iterator<Item = &Value> {
    rows.iter().filter(|row| row["type"] == "assistant")
}

fn report_steps(
    runner: &Runner,
    flight: &Flight,
    rows: &[Value],
    stopped: bool,
) -> Result<(), Refusal> {
    for (index, row) in assistant_rows(rows)
        .take(flight.steps() as usize)
        .enumerate()
    {
        let usage = crate::runner::usage::step(row);
        if !usage.is_reported()
            && (!row["time"]["completed"].is_number() || !row["error"].is_null())
        {
            continue;
        }
        let step = index as u64 + 1;
        let provider = row["model"]["providerID"].as_str().unwrap_or_default();
        let model = row["model"]["id"].as_str().unwrap_or_default();
        if stopped {
            runner.reconcile_stopped_step(flight, step, provider, model, usage)?;
        } else {
            runner.fork_step_report(
                crate::runner::host::OPENCODE2,
                &flight.fork_id,
                &flight.run_id,
                step,
                provider,
                model,
                usage,
                None,
            )?;
        }
    }
    Ok(())
}

impl Opencode2Host {
    fn server_for_fork(&self, runner: &Runner, fork: &ForkRecord) -> Result<&Self, Refusal> {
        let parent = runner
            .session(&fork.session_ref)?
            .ok_or_else(|| Refusal::transient("the fork's parent session isn't available"))?;
        self.server_for_content(parent.content.as_ref())
            .map_err(Refusal::from)
    }

    /// A late executor callback from an earlier question cannot borrow the current grant.
    pub(crate) async fn fork_tool_reply(
        &self,
        flight: &Flight,
        step: u64,
        message_id: &str,
    ) -> Option<Value> {
        let Ok(client) = self.fork_client().await else {
            return None;
        };
        let Ok(rows) = fork_rows_after(&client, &flight.child, question_of(flight), true).await
        else {
            return None;
        };
        let Ok(index) = usize::try_from(step.saturating_sub(1)) else {
            return None;
        };
        let row = assistant_rows(&rows).nth(index);
        row.filter(|row| row["id"] == message_id).cloned()
    }

    /// OpenCode finalizes the prior reply before asking to send another request.
    pub(crate) async fn report_fork_steps(
        &self,
        runner: &Runner,
        flight: &Flight,
    ) -> Result<(), Refusal> {
        if flight.steps() == 0 {
            return Ok(());
        }
        let failed = || Refusal::transient("the fork's model usage could not be read");
        let client = self.fork_client().await.map_err(|_| failed())?;
        let rows = fork_rows_after(&client, &flight.child, question_of(flight), true)
            .await
            .map_err(|_| failed())?;
        report_steps(runner, flight, &rows, false)
    }
}

impl Runner {
    pub(crate) fn opencode2_fork_parent(&self, native: &str) -> Option<String> {
        self.store
            .read("", |tx| match tx.fork_of_child(native)? {
                Some(id) => tx.fork::<ForkRecord>(&id),
                None => Ok(None),
            })
            .ok()
            .flatten()
            .map(|fork| fork.session_ref)
    }
}

/// Wait for the turn of the fork's question `question_mid`, already posted, to end,
/// answering what it came to, or the refusal of its model request.
async fn fork_wait(
    runner: &Runner,
    client: &thalamus_harness_opencode::v2::Client,
    fork: &ForkRecord,
    flight: &Flight,
    question_mid: &str,
) -> Result<ForkReply, Refusal> {
    let started = tokio::time::Instant::now();
    let mut seen_active = false;
    let tool_aware = flight.tool_run.get().is_some();
    loop {
        tokio::time::sleep(ASK_POLL).await;
        let elapsed = started.elapsed();
        if !tool_aware && elapsed > ASK_LIMIT {
            tracing::warn!(target: "runner", fork = %fork.fork_id,
                "a fork's question took too long; its turn is stopped");
            let _ = client.interrupt(&fork.child).await;
            let rows = fork_rows_after(client, &fork.child, question_mid, false)
                .await
                .unwrap_or_default();
            runner.fork_payer_rows(fork, &rows);
            let mut reply = ForkReply::failed(rows_reply(&rows).usage);
            reply.effort_applied = flight.effort_applied();
            return Ok(reply);
        }
        match client.active(&fork.child).await {
            Ok(true) => {
                seen_active = true;
                continue;
            }
            Ok(false) => {}
            Err(_) => continue,
        }
        let refused = flight.refusal();
        if let Some(refusal) = &refused {
            if REFUSALS.contains(&refusal.code.as_str()) {
                runner.fork_payer_rows(fork, &[]);
                return Err(refusal.clone());
            }
            tracing::warn!(target: "runner", fork = %fork.fork_id, code = %refusal.code,
                "the plugin couldn't make a fork's model request; the question fails");
        }
        let Ok(rows) = fork_rows_after(client, &fork.child, question_mid, tool_aware).await else {
            continue;
        };
        let settled = rows
            .iter()
            .rfind(|row| row["type"] == "assistant")
            .is_some_and(|row| {
                row["time"]["completed"].is_number()
                    || row.get("error").is_some_and(|e| !e.is_null())
            });
        if settled || seen_active || refused.is_some() || elapsed > START_LIMIT {
            runner.fork_payer_rows(fork, &rows);
            let mut reply = if tool_aware {
                let steps = flight.steps();
                report_steps(runner, flight, &rows, false)?;
                if flight
                    .tool_run
                    .get()
                    .is_some_and(|run| run.policy.allowed_tools.is_some())
                {
                    rows_reply_for_steps(&rows, steps)
                } else {
                    rows_reply(&rows)
                }
            } else {
                rows_reply(&rows)
            };
            reply.effort_applied = flight.effort_applied();
            return Ok(reply);
        }
    }
}

/// The refusal of a call on `fork` that needs the shared server while the host can't give
/// it one. The caller is told only that it may ask again, so the host's own reason
/// (`error`) is logged here.
fn server_unavailable(fork: &ForkRecord, error: &Value) -> Refusal {
    tracing::warn!(target: "runner", fork = %fork.fork_id, %error,
        "a fork's call couldn't reach the OpenCode 2 server");
    Refusal::transient("the OpenCode 2 server is unavailable")
}

/// Whether the OpenCode head `session` served a model request at or before its message
/// `at`. A stored prompt proves nothing was sent for it, and a reply row exists from the
/// moment its step starts; only one the server finished (`time.completed`) shows that a
/// request went out and was answered. The head's replies are read from the server newest
/// first, back from `at`, and the walk stops at the first finished one: each unfinished
/// reply before it is an attempt abandoned for a later one. A newer prompt still waiting
/// for its reply doesn't matter: the base is a request served by `at`.
pub(super) async fn served_through(
    runner: &Runner,
    session: &SessionRecord,
    at: &str,
) -> Result<(), Refusal> {
    let none = || base_unavailable("the session has sent no model request");
    let reference = &session.launch.session_ref;
    let head = session.host.as_ref().ok_or_else(none)?;
    let host = runner
        .host_for(session)
        .map_err(|_| Refusal::transient("the head's host isn't available"))?;
    let Some(mut through) = runner
        .store
        .read(reference, |tx| tx.entry_ordinal(&session.lineage, at))?
    else {
        return Err(none());
    };
    loop {
        let Some((mid, ordinal)) = runner.store.read(reference, |tx| {
            tx.fork_reply_through(&session.lineage, through)
        })?
        else {
            return Err(none());
        };
        let row = host
            .message(&session.key, &head.id, &mid)
            .await
            .map_err(|_| Refusal::transient("the head's messages couldn't be read"))?;
        let finished = row
            .and_then(|row| serde_json::from_str::<Value>(row.get()).ok())
            .is_some_and(|row| row["time"]["completed"].is_number());
        if finished {
            return Ok(());
        }
        let Some(before) = ordinal.checked_sub(1) else {
            return Err(none());
        };
        through = before;
    }
}

/// Delete fork child session `child` from the server. A child the server no longer holds
/// (someone deleted it behind the runner's back) is gone already, which is all deleting
/// it was for: the client answers the server's 404 as a successful delete. The error is
/// the reason the delete failed.
async fn delete_child(
    _forks: &state::Forks,
    client: &thalamus_harness_opencode::v2::Client,
    child: &str,
) -> Result<(), String> {
    #[cfg(test)]
    if let Some(reason) = _forks.test_delete_attempt() {
        return Err(reason);
    }
    client
        .remove(child)
        .await
        .map_err(|error| error.to_string())
}

/// The rows the fork's child session `child` stored after its question `question_mid`,
/// oldest first.
async fn fork_rows_after(
    client: &thalamus_harness_opencode::v2::Client,
    child: &str,
    question_mid: &str,
    require_question: bool,
) -> Result<Vec<Value>, thalamus_harness_opencode::http::ClientError> {
    let (mut rows, _) = client.messages(child, "desc", None, 50).await?;
    let at = rows.iter().position(|row| row["id"] == question_mid);
    rows.truncate(at.unwrap_or(if require_question { 0 } else { rows.len() }));
    rows.reverse();
    Ok(rows)
}
