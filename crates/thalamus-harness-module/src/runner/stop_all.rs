//! `session.stop_all` (llm-runner `stop_all`): stop everything a session has running.
//! Ordinary Stop (`run.cancel`) ends only the turn; work a tool provider runs for the
//! session (a handed-back call, a background command, a consult) goes on. A person who
//! wants all of it stopped asks for this instead: the runner ends the turn as an
//! immediate Stop does, then asks every tool provider of the session's plan to stop what
//! it runs for the session (`tool.stop_session`, tool-provider `stop-session/v1`), and
//! answers with each provider's reply. The whole of it shares one 15-second budget.
use super::*;
use cortexkit_role_llm_runner::stop_all::{
    self as contract, outcomes, ProviderStop, RunnerStop, StopAllReply,
};
use cortexkit_role_tool_provider::{ops::TOOL_STOP_SESSION, STOP_SESSION_V1};

/// How often the runner looks whether the cancelled turn's end is stored yet.
const TURN_END_POLL: std::time::Duration = std::time::Duration::from_millis(50);

impl Runner {
    pub(super) async fn stop_all(
        &self,
        binding: &Binding,
        params: &Value,
    ) -> Result<Value, Refusal> {
        let mut ended_run = None;
        let answer = self.stop_everything(binding, params, &mut ended_run).await;
        // One line for every request, refused ones included, as `run.cancel` logs: who
        // asked, the run it ended, and what it was answered.
        let session = binding.session_ref().unwrap_or_else(|_| "-".to_owned());
        let outcome = match &answer {
            Ok(reply) => reply.to_string(),
            Err(refusal) => format!("refused {}", refusal.code),
        };
        tracing::info!(target: "runner", session = %session, caller = ?binding.attested(),
            run_id = %ended_run.as_deref().unwrap_or("-"), outcome = %outcome,
            "session.stop_all");
        answer
    }

    /// [`Self::stop_all`]'s work. `ended_run` gets the run it ends, once that is known.
    async fn stop_everything(
        &self,
        binding: &Binding,
        params: &Value,
        ended_run: &mut Option<String>,
    ) -> Result<Value, Refusal> {
        let deadline =
            tokio::time::Instant::now() + std::time::Duration::from_millis(contract::BUDGET_MS);
        // A session of a harness whose runner doesn't declare the group doesn't have the
        // op.
        if !groups_for_harness(binding.harness()).contains(&groups::STOP_ALL) {
            return Err(Refusal::invalid("method"));
        }
        // The request is checked before anything is read or written.
        let request = contract::check_request(params.as_object().unwrap_or(&Map::new()))
            .map_err(Refusal::invalid)?;
        let session_ref = binding.session_ref()?;
        let session = self
            .session(&session_ref)?
            .ok_or_else(|| Refusal::not_owner(None))?;
        // Admitted as an immediate Stop is: the owner, or a sender the current plan
        // grants `interrupt`, by the route's attested principal. Checked on every
        // request, a repeated one included, so a revoked sender gets no stored reply.
        let attested = match binding.attested() {
            Some(Principal::Reserved { module_id }) => module_id.as_str(),
            _ => "",
        };
        if !contract::caller_is_admitted(
            session.owner.admits(binding),
            super::delivery::sender_for_plan(&session.senders, attested),
            &session.senders,
        ) {
            return Err(Refusal::not_owner(Some(&session.owner)));
        }
        if let Some(first) = self
            .store
            .read(&session_ref, |tx| tx.stop_all_reply(&request.request_id))?
        {
            return Ok(first);
        }
        let addressed: Option<RunRecord> = match &request.run_id {
            Some(run_id) => Some(
                self.store
                    .read(&session_ref, |tx| tx.run(run_id))?
                    .ok_or_else(|| Refusal::invalid("run_id"))?,
            ),
            None => None,
        };
        // The addressed run, or without one the session's active run, ends as `run.cancel`
        // with `at: "now"` ends it; a run that already ended needs nothing.
        let ending = match &addressed {
            Some(run) => (!run.terminal()).then(|| run.run_id.clone()),
            None => self.active_run_id(&session_ref),
        };
        ended_run.clone_from(&ending);
        if let Some(run_id) = &ending {
            let params = json!({"run_id": run_id, "at": "now"});
            match self.self_ref.upgrade() {
                // The Stop counts against the budget too. It runs as a task of its own, so
                // a host slow to stop never holds the reply past the budget, and a Stop the
                // budget runs out on still finishes rather than leaving the host half
                // stopped. Each provider is then reported `no_answer`: none could be asked
                // within the budget, as providers are asked only once the turn has ended.
                Some(runner) => {
                    let binding = binding.clone();
                    let stop = tokio::spawn(async move { runner.cancel(&binding, &params).await });
                    match tokio::time::timeout_at(deadline, stop).await {
                        Ok(Ok(answer)) => {
                            answer?;
                        }
                        Ok(Err(error)) => {
                            tracing::warn!(target: "runner", session = %session_ref, %error,
                                "stop_all: the turn's Stop failed");
                            return Err(Refusal::transient("the turn could not be stopped"));
                        }
                        Err(_) => {}
                    }
                }
                None => {
                    self.cancel(binding, &params).await?;
                }
            }
        }
        // Providers are asked only once the turn's end is stored.
        let ended = match &ending {
            Some(run_id) => self.turn_end_stored(&session_ref, run_id, deadline).await,
            None => true,
        };
        let providers = stop_providers(&session, addressed.as_ref());
        let replies = if ended {
            self.ask_providers_to_stop(&session, &providers, &request.request_id, deadline)
                .await
        } else {
            // The budget ran out before the turn's end was stored, so no provider could be
            // asked within it.
            tracing::warn!(target: "runner", session = %session_ref,
                "stop_all: the cancelled turn's end was not stored within the budget");
            providers
                .iter()
                .map(|provider| ProviderStop::new(provider, outcomes::NO_ANSWER))
                .collect()
        };
        // Work of the runner's own for the session (none it can stop yet) would be listed
        // in `runner.items`.
        let reply = serde_json::to_value(StopAllReply::new(replies, RunnerStop::new(Vec::new())))
            .expect("a stop reply is JSON");
        // The first complete reply is stored before anyone is answered; a request that
        // raced this one with the same id is answered with whichever was stored first.
        Ok(self.store.write(&session_ref, |tx| {
            tx.keep_stop_all_reply(&request.request_id, &reply, crate::now().0)
        })?)
    }

    /// Wait until run `run_id`'s end is stored, or `deadline` passes. Answers whether it
    /// ended. The host reports the cancelled turn's end on its own; asking it to catch up
    /// and observing each time makes the end stored as soon as the host has it.
    async fn turn_end_stored(
        &self,
        session_ref: &str,
        run_id: &str,
        deadline: tokio::time::Instant,
    ) -> bool {
        let ended = || {
            let run: Option<RunRecord> = self
                .store
                .read(session_ref, |tx| tx.run(run_id))
                .ok()
                .flatten();
            run.is_none_or(|run| run.terminal())
        };
        loop {
            if ended() {
                return true;
            }
            let observed = tokio::time::timeout_at(deadline, async {
                self.catch_up(session_ref).await;
                self.observe(session_ref).await;
            })
            .await;
            if ended() {
                return true;
            }
            if observed.is_err() || tokio::time::Instant::now() + TURN_END_POLL > deadline {
                return false;
            }
            tokio::time::sleep(TURN_END_POLL).await;
        }
    }

    /// Ask each of `providers` to stop the session's work, in parallel, on the session's
    /// own bound route to it, within `deadline`. One provider's failure never holds up
    /// another's reply.
    async fn ask_providers_to_stop(
        &self,
        session: &SessionRecord,
        providers: &[String],
        request_id: &str,
        deadline: tokio::time::Instant,
    ) -> Vec<ProviderStop> {
        let unreachable = |provider: &String| ProviderStop::new(provider, outcomes::UNREACHABLE);
        let (Some(tools), Some(host), Some(scope)) = (
            self.plan_provider(),
            session.host.as_ref(),
            session.launch.scope.as_ref(),
        ) else {
            return providers.iter().map(unreachable).collect();
        };
        // Only a provider whose manifest declares `stop-session/v1` serves the op.
        let declared =
            match tokio::time::timeout_at(deadline, tools.modules_providing(STOP_SESSION_V1)).await
            {
                Ok(Ok(declared)) => declared,
                Ok(Err(_)) => return providers.iter().map(unreachable).collect(),
                Err(_) => {
                    return providers
                        .iter()
                        .map(|provider| ProviderStop::new(provider, outcomes::NO_ANSWER))
                        .collect()
                }
            };
        // The route binds as the session's tool routes do, so the provider finds the
        // session's work by the bind's attested key, never by anything in the request.
        let bind = crate::native_tools::tool_bind(&host.native_id.0, Some(&session.session_bind()));
        let asks = providers.iter().map(|provider| {
            let tools = tools.clone();
            let bind = bind.clone();
            let declared = declared.contains(provider);
            async move {
                if !declared {
                    return ProviderStop::new(provider, outcomes::NOT_DECLARED);
                }
                let asked = tokio::time::timeout_at(deadline, async {
                    let opened = tools.open(provider, Some(&bind), Some(scope)).await?;
                    let left = deadline.saturating_duration_since(tokio::time::Instant::now());
                    let reply = opened
                        .route
                        .request(
                            json!({"name": TOOL_STOP_SESSION,
                                "arguments": {"request_id": request_id}}),
                            left,
                        )
                        .await;
                    let _ = tokio::time::timeout(
                        std::time::Duration::from_millis(250),
                        opened.route.close(),
                    )
                    .await;
                    reply
                })
                .await;
                match asked {
                    Ok(Ok(reply)) => provider_reply(provider, reply),
                    Ok(Err(crate::native_tools::Outcome::DeadlineExceeded)) | Err(_) => {
                        ProviderStop::new(provider, outcomes::NO_ANSWER)
                    }
                    Ok(Err(outcome)) => {
                        tracing::warn!(target: "runner", provider, ?outcome,
                            "stop_all: a provider could not be asked to stop");
                        ProviderStop::new(provider, outcomes::UNREACHABLE)
                    }
                }
            }
        });
        futures_util::future::join_all(asks).await
    }
}

/// A provider's answer as the reply carries it: its items and count of omitted ones,
/// passed through as they came, unknown kinds, outcomes and members included.
fn provider_reply(provider: &str, reply: Value) -> ProviderStop {
    // The answer is the reply's body; a relay may wrap it in `result`.
    let body = match reply.get("items") {
        Some(_) => reply,
        None => reply.get("result").cloned().unwrap_or(reply),
    };
    let mut stop = ProviderStop::new(provider, outcomes::ANSWERED);
    if let Some(items) = body.get("items").and_then(Value::as_array) {
        stop = stop.with_items(items.clone());
    }
    if let Some(more) = body.get("more").and_then(Value::as_u64) {
        stop = stop.with_more(more);
    }
    stop
}

/// The providers asked to stop the session's work, each once, in name order: the tool
/// providers of the session's applied plan, and those the addressed run's recorded calls
/// went to. A plan changes only at a run boundary, so the applied plan is the active run's
/// frozen plan, and with none active the most recent run's; a provider removed before the
/// most recent run is in neither, and is not asked.
fn stop_providers(session: &SessionRecord, run: Option<&RunRecord>) -> Vec<String> {
    let mut providers: std::collections::BTreeSet<String> = session
        .launch
        .selections
        .iter()
        .map(|selection| selection.module_id.clone())
        .collect();
    providers.extend(
        session
            .registrations
            .iter()
            .map(|registration| registration.module_id.clone()),
    );
    providers.extend(
        run.into_iter()
            .flat_map(|run| &run.calls)
            .filter_map(|call| call.dispatched_to.clone()),
    );
    // The runner's own tools (`submit_result`) run in no provider.
    providers.remove(crate::native_tools::RUNNER_TOOL_MODULE);
    providers.into_iter().collect()
}
