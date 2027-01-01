//! `session.stop_all` (llm-runner `stop_all`): stop a run and request provider cleanup.
//! Ordinary Stop (`run.cancel`) ends only the turn; work a tool provider runs for the
//! session (a handed-back call, a background command, a consult) may go on. The runner
//! cancels the named or current run as an immediate Stop does, then asks the eligible
//! tool providers to stop their work for the session (`tool.stop_session`, tool-provider
//! `stop-session/v1`). Each provider gets an outcome in the reply, even if it wasn't
//! contacted. The spawned cancellation, end polling and provider calls share a
//! 15-second deadline.
//!
//! A provider stops whatever runs for the session at that moment. So no prompt goes out
//! until every provider has answered: a message that waited would otherwise start its turn
//! in between, and lose that turn's commands. A paused turn, which another run than the stopped
//! one can have, goes on only then, too.
use super::*;
use crate::native_tools::tool_routes;
use cortexkit_role_llm_runner::{
    run::cancel_reason::PERSON_STOPPED,
    stop_all::{self as contract, outcomes, ProviderStop, RunnerStop, StopAllReply},
};
use cortexkit_role_tool_provider::{
    ops::TOOL_STOP_SESSION, PROVIDES as TOOL_PROVIDER, STOP_SESSION_V1,
};

/// How often the runner looks whether the cancelled turn's end is stored yet.
const TURN_END_POLL: std::time::Duration = std::time::Duration::from_millis(50);

/// The `session.stop_all` requests in progress: the session, the request's id, and the lock that
/// repeats of the same request take one after the other.
pub(super) type InProgress = BTreeMap<(String, String), Arc<tokio::sync::Mutex<()>>>;

/// A `session.stop_all` in progress. While one is there, no prompt of its session goes out, and
/// no turn that waited goes on.
pub(super) struct Stopping<'a> {
    runner: &'a Runner,
    request: (String, String),
    turn: Option<tokio::sync::OwnedMutexGuard<()>>,
}

impl Drop for Stopping<'_> {
    fn drop(&mut self) {
        let mut stopping = self.runner.stopping_everything.lock().unwrap();
        self.turn = None;
        // A repeat that waits for its turn keeps the entry.
        if stopping
            .get(&self.request)
            .is_none_or(|lock| Arc::strong_count(lock) > 1)
        {
            return;
        }
        stopping.remove(&self.request);
        // A message that waited for this starts its turn now, not with the next event.
        if let (Some(runner), Ok(tokio)) = (
            self.runner.self_ref.upgrade(),
            tokio::runtime::Handle::try_current(),
        ) {
            let session_ref = self.request.0.clone();
            tokio.spawn(async move { runner.observe(&session_ref).await });
        }
    }
}

impl Runner {
    /// Whether a `session.stop_all` still waits for the turn's end or for a provider.
    pub(super) fn stops_everything(&self, session_ref: &str) -> bool {
        self.stopping_everything
            .lock()
            .unwrap()
            .keys()
            .any(|(session, _)| session == session_ref)
    }

    /// Wait for the same request, if it is still in progress: its reply is this one's too. It
    /// ends soon after its budget.
    pub(super) async fn stop_everything_turn(
        &self,
        session_ref: &str,
        request_id: &str,
    ) -> Stopping<'_> {
        let request = (session_ref.to_owned(), request_id.to_owned());
        let lock = self
            .stopping_everything
            .lock()
            .unwrap()
            .entry(request.clone())
            .or_default()
            .clone();
        let mut stopping = Stopping {
            runner: self,
            request,
            turn: None,
        };
        stopping.turn = Some(lock.lock_owned().await);
        stopping
    }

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
        let _stopping = self
            .stop_everything_turn(&session_ref, &request.request_id)
            .await;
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
        // The addressed run, or without one the session's current run, ends as `run.cancel`
        // with `at: "now"` ends it; a run that already ended needs nothing. The current run
        // can still be stored as `pending`: the host has its prompt but hasn't reported it.
        //
        // A request that was refused because the run didn't end in time, or that a restart cut
        // off, is for the same run when it is repeated. Once the session has begun a later turn
        // it does nothing at all: the providers stop everything of the session, that turn's work
        // too, and the person meant the turn before it.
        let current = self.current_run_to_cancel(&session_ref)?;
        let unfinished = self
            .store
            .read(&session_ref, |tx| tx.stop_start(&request.request_id))?;
        if let Some(start) = &unfinished {
            let current = current.as_deref();
            if self
                .store
                .read(&session_ref, |tx| tx.turn_since(start, current))?
            {
                return Err(Refusal::new(
                    errors::STOP_ALL_SUPERSEDED,
                    "the session has begun another turn since this stop was asked for",
                    None,
                ));
            }
        }
        let ending = match (&addressed, &unfinished) {
            (Some(run), _) => (!run.terminal()).then(|| run.run_id.clone()),
            (None, Some(start)) => start.run_id.clone(),
            (None, None) => current,
        };
        ended_run.clone_from(&ending);
        if unfinished.is_none() {
            let now = crate::now().0;
            self.store.write(&session_ref, |tx| {
                tx.note_stop_start(&request.request_id, ending.as_deref(), now)
            })?;
        }
        self.cancel_history_intake(&session_ref);
        if let Some(run_id) = &ending {
            // Only a program that a person told to stop everything sends this request.
            let params = json!({"run_id": run_id, "at": "now", "reason": PERSON_STOPPED});
            match self.self_ref.upgrade() {
                // The Stop counts against the budget too. It runs as a task of its own, so
                // a host slow to stop never holds the reply past the budget, and a Stop the
                // budget runs out on still finishes rather than leaving the host half
                // stopped. The same deadline still applies to end polling and the
                // provider phase.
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
        // Wait for the run to become terminal or absent before asking providers.
        let ended = match &ending {
            Some(run_id) => self.turn_end_stored(&session_ref, run_id, deadline).await,
            None => true,
        };
        if !ended {
            // No reply is stored, so the same request asks the providers when it is repeated.
            tracing::warn!(target: "runner", session = %session_ref,
                "stop_all: the cancelled turn's end was not stored within the budget");
            return Err(Refusal::new(
                errors::STOP_ALL_TURN_NOT_ENDED,
                "the turn hasn't ended yet",
                None,
            ));
        }
        let providers = self.stop_targets(&session_ref, &session, addressed.as_ref())?;
        let replies = {
            let _move_activity =
                self.move_activity(&session_ref, crate::agent_data::freeze::Work::Write)?;
            self.ask_providers_to_stop(&session, &providers, &request.request_id, deadline)
                .await
        };
        // Work of the runner's own for the session (none it can stop yet) would be listed
        // in `runner.items`.
        let reply = serde_json::to_value(StopAllReply::new(replies, RunnerStop::new(Vec::new())))
            .expect("a stop reply is JSON");
        // The first complete reply is stored before anyone is answered.
        Ok(self.store.write(&session_ref, |tx| {
            tx.keep_stop_all_reply(&request.request_id, &reply, crate::now().0)
        })?)
    }

    /// Poll until the store says that `run_id` has ended, within `deadline`, catching up and
    /// observing the host between reads. A run that isn't there has ended, too. A read that fails
    /// says nothing, so the next one decides.
    async fn turn_end_stored(
        &self,
        session_ref: &str,
        run_id: &str,
        deadline: tokio::time::Instant,
    ) -> bool {
        let ended = || {
            self.store
                .read(session_ref, |tx| tx.run_state::<RunRecord>(run_id))
                .is_ok_and(|run| run.is_none_or(|run| run.terminal()))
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
    /// own bound route to it, within `deadline`. Each attempt produces its own outcome;
    /// the combined reply waits for all of them.
    async fn ask_providers_to_stop(
        &self,
        session: &SessionRecord,
        providers: &[StopTarget],
        request_id: &str,
        deadline: tokio::time::Instant,
    ) -> Vec<ProviderStop> {
        let unreachable = |target: &StopTarget| target.reply(outcomes::UNREACHABLE);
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
                        .map(|target| target.reply(outcomes::NO_ANSWER))
                        .collect()
                }
            };
        // The daemon lists another computer's tools only while that computer is connected.
        let connected = if providers.iter().any(|target| target.peer.is_some()) {
            tokio::time::timeout_at(deadline, tools.modules_providing(TOOL_PROVIDER))
                .await
                .ok()
                .and_then(Result::ok)
                .unwrap_or_default()
        } else {
            Vec::new()
        };
        // The route binds as the session's tool routes do, so the provider finds the
        // session's work by the bind's attested key, never by anything in the request.
        let bind = session.session_bind();
        let asks = providers.iter().map(|target| {
            let tools = tools.clone();
            let provider = &target.module;
            let bind = crate::native_tools::tool_bind_for(&host.native_id.0, Some(&bind), provider);
            let declared = declared.contains(provider);
            let away = target.peer.is_some() && !connected.contains(provider);
            async move {
                if !declared {
                    return target.reply(if away {
                        outcomes::UNREACHABLE
                    } else {
                        outcomes::NOT_DECLARED
                    });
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
                    Ok(Ok(reply)) => provider_reply(target, reply),
                    Ok(Err(crate::native_tools::Outcome::DeadlineExceeded)) | Err(_) => {
                        target.reply(outcomes::NO_ANSWER)
                    }
                    Ok(Err(outcome)) => {
                        tracing::warn!(target: "runner", provider, ?outcome,
                            "stop_all: a provider could not be asked to stop");
                        target.reply(outcomes::UNREACHABLE)
                    }
                }
            }
        });
        futures_util::future::join_all(asks).await
    }

    /// The providers to ask, each once: those of the session's recorded selections and
    /// registrations, those that a call of the named `run` went to, and those on the other
    /// computers that the plan in force or such a call names. A computer is named as the plan
    /// names it now, or as the call's own route did. The runner's own tools have no provider.
    fn stop_targets(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        run: Option<&RunRecord>,
    ) -> Result<Vec<StopTarget>, Refusal> {
        let selected = session.launch.selections.iter().map(|s| &s.module_id);
        let registered = session.registrations.iter().map(|r| &r.module_id);
        let mut modules: BTreeMap<String, Option<String>> = selected
            .chain(registered)
            .map(|module| (module.clone(), None))
            .collect();
        let routes = tool_routes::frozen(&session.frozen).map_err(|error| {
            Refusal::transient(&format!("the plan's computers can't be read: {error}"))
        })?;
        for offered in routes.values() {
            for route in &offered.routes.values {
                if tool_routes::on_another_computer(&route.provider) {
                    modules.insert(route.provider.clone(), Some(route.value.clone()));
                }
            }
        }
        if let Some(run) = run {
            let called = run
                .calls
                .iter()
                .filter_map(|call| call.dispatched_to.clone());
            for module in called.filter(|module| !tool_routes::on_another_computer(module)) {
                modules.entry(module).or_insert(None);
            }
            let from = run.started_at.unwrap_or_default();
            let to = run.ended_at.unwrap_or(u64::MAX);
            let routed = self
                .store
                .read(session_ref, |tx| tx.routed_calls_between(from, to))?;
            for (module, computer) in routed {
                modules.entry(module).or_insert(Some(computer));
            }
        }
        modules.remove(crate::native_tools::RUNNER_TOOL_MODULE);
        let mut targets: Vec<_> = modules
            .into_iter()
            .map(|(module, computer)| StopTarget::new(module, computer))
            .collect();
        targets.sort_unstable();
        Ok(targets)
    }
}

/// A provider that a stop asks.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct StopTarget {
    /// Its module id on the computer where it runs.
    provider: String,
    /// The computer, when it isn't this one.
    peer: Option<String>,
    /// The module id that this computer's daemon has it under.
    module: String,
}

impl StopTarget {
    /// `module` on this computer, or `fed:<peer>:<module>` on another one that is called
    /// `computer`. Without a recorded name, the peer's own id stands for it.
    fn new(module: String, computer: Option<String>) -> Self {
        let mut parts = module
            .strip_prefix("fed:")
            .unwrap_or_default()
            .splitn(2, ':');
        let (provider, peer) = match (parts.next(), parts.next()) {
            (Some(peer), Some(provider)) => {
                let peer = computer.unwrap_or_else(|| peer.to_owned());
                (provider.to_owned(), Some(peer))
            }
            _ => (module.clone(), None),
        };
        Self {
            provider,
            peer,
            module,
        }
    }

    fn reply(&self, outcome: &str) -> ProviderStop {
        let stop = ProviderStop::new(&self.provider, outcome);
        match &self.peer {
            Some(peer) => stop.with_peer(peer),
            None => stop,
        }
    }
}

/// Copy a provider's `items` array verbatim and its `more` count when present and valid.
/// Unknown fields inside an item are retained, but other top-level fields are not copied.
fn provider_reply(target: &StopTarget, reply: Value) -> ProviderStop {
    // The answer is the reply's body; a relay may wrap it in `result`.
    let body = match reply.get("items") {
        Some(_) => reply,
        None => reply.get("result").cloned().unwrap_or(reply),
    };
    let mut stop = target.reply(outcomes::ANSWERED);
    if let Some(items) = body.get("items").and_then(Value::as_array) {
        stop = stop.with_items(items.clone());
    }
    if let Some(more) = body.get("more").and_then(Value::as_u64) {
        stop = stop.with_more(more);
    }
    stop
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The providers are asked once the turn has ended. A record that can't be read doesn't say
    /// that it has.
    #[tokio::test(start_paused = true)]
    async fn a_run_that_cannot_be_read_has_not_ended() {
        let f = crate::runner::stand_in::fixture();
        let binding = crate::runner::stand_in::owner();
        let session = binding.session_ref().unwrap();
        let send = json!({"send_id": "a", "prompt": "answer"});
        let sent = f.call(&binding, "session.send", send).await.unwrap();
        f.handover_finished(&session).await;
        let run = sent["run_id"].as_str().unwrap();
        let ended = || {
            let deadline = tokio::time::Instant::now() + std::time::Duration::from_millis(1);
            f.runner.turn_end_stored(&session, run, deadline)
        };
        assert!(!ended().await);
        let write = |record: &str| {
            let sql = "UPDATE harness_runner_run SET record=?1 WHERE run_id=?2";
            let changed = f.store.with_conn(|conn| conn.execute(sql, [record, run]));
            assert_eq!(changed.unwrap(), 1);
        };
        let read = "SELECT record FROM harness_runner_run WHERE run_id=?1";
        let record: String = f
            .store
            .with_conn(|conn| conn.query_row(read, [run], |row| row.get(0)))
            .unwrap();
        write("{}");
        assert!(!ended().await);
        write(&record);
        f.host.answer(&f.host.only(), "answer");
        f.observe(&session).await;
        assert!(ended().await);
    }
}
