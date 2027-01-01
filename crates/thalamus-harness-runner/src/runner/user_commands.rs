//! Person-only owner relay (llm-runner CONTRACT §9.10).
//!
//! No host menu is registered here. Host built-in/user-name aliases belong to the
//! menu adapter. Duplicate command names within a provider catalog or across plan
//! providers refuse admission.
//! Invocation records live outside SessionRecord and never use transcript events,
//! notices, tool dispatch, or the model-input lane.
//! An unconfirmed forward has the terminal `outcome_unknown` state: a lost reply
//! cannot establish that the person's action failed.
use super::*;
use cortexkit_role_llm_runner::user_commands::{
    UserCommandReply, UserCommandStatus, OUTCOME_UNKNOWN,
};
use sha2::{Digest, Sha256};
use std::collections::VecDeque;
mod tasks;
pub(super) use tasks::Tasks;

const PULL_MS: u64 = 5_000;
const HOUR_MS: u64 = 60 * 60 * 1000;
const SEEN_LIMIT: usize = 256;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Invocation {
    pub invocation_id: String,
    pub call_key: String,
    provider: String,
    first: Option<UserCommandReply>,
    latest: Option<UserCommandReply>,
    #[serde(default)]
    forwarded: bool,
    progress: Vec<String>,
    #[serde(deserialize_with = "bounded_seen")]
    seen: VecDeque<String>,
    /// No longer read: the module reads each provider's late results through one shared
    /// cursor (`native_tools::LateFeed`). Kept, always null, so an older build can still
    /// read a record this one wrote.
    #[serde(default)]
    cursor: Value,
    started_ms: u64,
    next_pull_ms: u64,
    pub terminal_ms: Option<u64>,
}

fn bounded_seen<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<VecDeque<String>, D::Error> {
    let seen = VecDeque::<String>::deserialize(deserializer)?;
    Ok(seen
        .into_iter()
        .rev()
        .take(SEEN_LIMIT)
        .map(|value| {
            if value.len() == 64
                && value
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
            {
                value
            } else {
                format!("{:x}", Sha256::digest(value.as_bytes()))
            }
        })
        .collect::<VecDeque<_>>()
        .into_iter()
        .rev()
        .collect())
}

impl Invocation {
    fn answer(&self) -> Result<Value, Refusal> {
        let first = self
            .first
            .as_ref()
            .ok_or_else(|| Refusal::transient("Stored user-command reply is unavailable."))?;
        let reply = self
            .latest
            .as_ref()
            .filter(|reply| reply.is_outcome_unknown())
            .unwrap_or(first);
        Ok(json!({"call_key": self.call_key, "reply": reply}))
    }
    fn status(&self) -> Result<Value, Refusal> {
        let latest = self
            .latest
            .as_ref()
            .ok_or_else(|| Refusal::transient("Stored user-command reply is unavailable."))?;
        Ok(json!(UserCommandStatus {
            state: latest.state.clone(),
            text: latest.text.clone(),
            progress: self.progress.clone(),
            job: latest.job.clone(),
        }))
    }
    fn finish(&mut self, reply: UserCommandReply, now: u64) {
        self.latest = Some(reply);
        self.terminal_ms = Some(now);
        self.seen.clear();
    }
    fn progress(&mut self, text: String) {
        self.progress.push(text);
        while self.progress.len() > 20
            || self.progress.iter().map(String::len).sum::<usize>() > 64 * 1024
        {
            self.progress.remove(0);
        }
    }
    fn uncertain(&mut self, text: &str, now: u64) {
        let reply = if self.forwarded || self.first.is_some() {
            UserCommandReply::new(OUTCOME_UNKNOWN, text)
        } else {
            UserCommandReply::new("failed", "The command was not forwarded.")
        };
        if self.first.is_none() {
            self.first = Some(reply.clone());
        }
        self.finish(reply, now);
    }
    /// The store came back from the backup with this command open. The computer that the
    /// backup is from may have forwarded it since, also one that this copy says wasn't, so
    /// nobody can tell whether it ran.
    pub(super) fn came_from_backup(&mut self, now: u64) {
        let reply = UserCommandReply::new(
            OUTCOME_UNKNOWN,
            "This command was still open when the backup was made. It may have run, and it will not be sent again.",
        );
        self.first.get_or_insert_with(|| reply.clone());
        self.finish(reply, now);
    }
    /// End the wait for a result. `looked` says whether the results could be read.
    fn cutoff(&mut self, looked: bool, now: u64) {
        let message = if looked {
            "No result arrived within one hour. The command may have run; the job may still be running."
        } else {
            "The command ran for longer than one hour, and its result can't be read. It may have finished; the job may still be running."
        };
        self.uncertain(message, now);
    }
    fn active(&self) -> bool {
        self.first.is_some() && self.terminal_ms.is_none()
    }
    fn resolve_pending(&mut self, now: u64) -> bool {
        if self.first.is_some() {
            return false;
        }
        self.uncertain(
            "This command may have run, but its reply was lost. It will not be sent again.",
            now,
        );
        true
    }
    fn remember(&mut self, event: &str) -> bool {
        // A command reads its stored entries again on every pull, so each is applied once,
        // by a bounded window of event-id fingerprints.
        let fingerprint = format!("{:x}", Sha256::digest(event.as_bytes()));
        if self.seen.contains(&fingerprint) {
            return false;
        }
        self.seen.push_back(fingerprint);
        while self.seen.len() > SEEN_LIMIT {
            self.seen.pop_front();
        }
        true
    }
    /// Apply the command's late-results entries, each once (by event id), in the order
    /// the provider wrote them.
    fn apply_late(&mut self, entries: &[Value], now: u64) {
        for entry in entries {
            if entry["call_key"] != self.call_key || !self.active() {
                continue;
            }
            let Some(event) = entry["event_id"].as_str() else {
                continue;
            };
            if !self.remember(event) {
                continue;
            }
            match entry["kind"].as_str() {
                Some("progress") => {
                    if let Some(text) = entry["text"].as_str().filter(|text|text.len()<=64*1024) { self.progress(text.into()); }
                }
                Some("result") => {
                    if let Ok(reply) = serde_json::from_value::<UserCommandReply>(entry["result"].clone()) {
                        if matches!(reply.state.as_str(),"done"|"failed") && reply.check().is_ok() { self.finish(reply,now); }
                    }
                }
                // Runner CONTRACT §9.10 bounds pulls at one hour.
                // Tool-provider CONTRACT §7 says not_started never ran, whereas
                // expired lost its result. Neither contract pins the runner's
                // replies for these cases; only confirmed non-execution is failed.
                Some("not_started") => self.finish(UserCommandReply::new("failed","The provider reports this command never started."),now),
                Some("expired") => self.uncertain("The provider's result expired before it was read. The command may have run, but its result is unknown.",now),
                _ => {},
            }
        }
    }
}

struct CommandRoute {
    session: String,
    scope: Option<crate::management::SessionScope>,
    bind: crate::native_tools::SessionBind,
}
impl From<&SessionRecord> for CommandRoute {
    fn from(session: &SessionRecord) -> Self {
        Self {
            session: session.session.clone(),
            scope: session.launch.scope.clone(),
            bind: session.session_bind(),
        }
    }
}

/// The session a user command acts on: the route's. A caller written for llm-runner 0.7
/// still names it as `session_ref`, which llm-runner 0.8.1 accepts and ignores.
fn request_session(binding: &Binding, _params: &Value) -> Result<String, Refusal> {
    binding.session_ref()
}

pub(super) fn missing_policy() -> Refusal {
    Refusal::new(
        "user_command_state_missing",
        "The session's person-only command policy is unavailable.",
        None,
    )
}

fn string<'a>(params: &'a Value, field: &str) -> Result<&'a str, Refusal> {
    params
        .get(field)
        .and_then(Value::as_str)
        .ok_or_else(|| Refusal::invalid(field))
}

impl Runner {
    pub(super) async fn poll_user_commands(
        &self,
        session_ref: &str,
        session: &SessionRecord,
    ) -> Result<(), Refusal> {
        // Callers hold the session lock only for this short scheduling pass.
        // Deletion owns durable command cleanup. Ended sessions only forget
        // process-local pull state here, without erasing records on each tick.
        // Pull tasks have a separate, non-queuing global cap.
        if session.ended_reason.is_some() || session.expired_at.is_some() {
            self.command_tasks.forget_session(session_ref);
            if session.expired_at.is_some() {
                self.outlines.drop_chat(session_ref);
            }
            return Ok(());
        }
        self.offer_late_sources(session_ref, session);
        self.poll_commands(session_ref).await
    }

    pub(super) async fn poll_sweep_user_commands(
        &self,
        session_ref: &str,
        session: &super::sweep::SweepSession,
    ) -> Result<(), Refusal> {
        if session.ended_reason.is_some() || session.expired_at.is_some() {
            self.command_tasks.forget_session(session_ref);
            if session.expired_at.is_some() {
                self.outlines.drop_chat(session_ref);
            }
            return Ok(());
        }
        let bind = if self.mode == super::RunnerMode::Personal {
            self.session(session_ref)?
                .map(|record| record.session_bind())
                .unwrap_or_else(|| {
                    crate::native_tools::SessionBind::new(&session.harness, &session.session)
                })
        } else {
            crate::native_tools::SessionBind::new(&session.harness, &session.session)
        };
        self.offer_sources(
            session_ref,
            session.scope.as_ref(),
            session.providers(),
            &bind,
        );
        self.poll_commands(session_ref).await
    }

    async fn poll_commands(&self, session_ref: &str) -> Result<(), Refusal> {
        self.expire_commands_if_needed(session_ref)?;
        let now = self.now();
        if !self
            .store
            .snapshot(session_ref, |tx| tx.commands_due(now))?
        {
            return Ok(());
        }
        let records: Vec<Invocation> = self
            .store
            .snapshot(session_ref, |tx| tx.due_user_commands(now))?;
        for mut record in records {
            if record.first.is_none() {
                if self
                    .command_tasks
                    .flight(session_ref, &record.invocation_id, &record.call_key)
                    .is_some()
                {
                    continue;
                }
                record.resolve_pending(now);
                self.store
                    .write(session_ref, |tx| tx.put_user_command(&record))?;
                continue;
            }
            if now < self.command_tasks.started_ms.saturating_add(PULL_MS) {
                continue;
            }
            let Some(mut permit) =
                self.command_tasks
                    .pull(session_ref, &record.call_key, now, PULL_MS)
            else {
                continue;
            };
            let Some(runner) = self.command_tasks.runner.upgrade() else {
                continue;
            };
            let session_ref = session_ref.to_owned();
            tokio::spawn(async move {
                match runner
                    .pull_user_command(&session_ref, &record.call_key)
                    .await
                {
                    Ok(active) if !active => permit.finished(),
                    Err(error) => {
                        tracing::warn!(target:"runner",?error,"user command status pull will retry")
                    }
                    _ => {}
                }
                permit.retry_at(runner.now().saturating_add(PULL_MS));
            });
        }
        Ok(())
    }

    /// Offer this session's routes for reading the late-results feed of every provider
    /// its plan names for tools or commands. The feed can then drain supported providers
    /// even when nobody is waiting: a provider keeps unacknowledged results after the
    /// module restarts or the call gives up.
    fn offer_late_sources(&self, session_ref: &str, session: &SessionRecord) {
        let providers: std::collections::BTreeSet<&str> = session
            .launch
            .selections
            .iter()
            .map(|selection| selection.module_id.as_str())
            .chain(
                session
                    .baseline
                    .user_commands
                    .iter()
                    .map(|command| command.provider.as_str()),
            )
            .collect();
        self.offer_sources(
            session_ref,
            session.launch.scope.as_ref(),
            providers,
            &session.session_bind(),
        );
    }

    fn offer_sources(
        &self,
        session_ref: &str,
        scope: Option<&crate::management::SessionScope>,
        providers: std::collections::BTreeSet<&str>,
        bind: &crate::native_tools::SessionBind,
    ) {
        let (Some(plans), Some(scope)) = (&self.plans, scope) else {
            return;
        };
        if providers.is_empty() || self.has_left(session_ref) {
            return;
        }
        for provider in providers {
            crate::native_tools::keep_late_source(&self.ledger, provider, session_ref, || {
                Arc::new(crate::native_tools::RouteSource::opening(
                    plans.clone(),
                    provider,
                    &bind.identity.session,
                    Some(bind),
                    scope.clone(),
                ))
            });
        }
        // A destination can commit a move while the source offers its routes. If the
        // move retired the offers before the loop finished, remove the new ones too.
        if self.has_left(session_ref) {
            crate::native_tools::retire_late_session(&self.ledger, session_ref);
        }
    }

    fn expire_commands_if_needed(&self, session_ref: &str) -> Result<(), Refusal> {
        let now = self.now();
        if self
            .store
            .snapshot(session_ref, |tx| tx.commands_expired(now))?
        {
            self.store
                .write(session_ref, |tx| tx.expire_user_commands(now))?;
        }
        Ok(())
    }

    async fn pull_user_command(&self, session_ref: &str, key: &str) -> Result<bool, Refusal> {
        let began = self.now();
        let (record, route) = {
            let _guard = self.lock(session_ref).await;
            let Some(session) = self.session(session_ref)? else {
                return Ok(false);
            };
            if session.ended_reason.is_some() || session.expired_at.is_some() {
                return Ok(false);
            }
            let Some(record): Option<Invocation> = self
                .store
                .snapshot(session_ref, |tx| tx.user_command_key(key))?
            else {
                return Ok(false);
            };
            if !record.active() {
                return Ok(false);
            }
            (record, CommandRoute::from(&session))
        };
        // The provider's feed holds every session's late results. The module's one poller
        // for the provider reads it and stores each entry; the pull asks it for a read
        // that starts now, waits for that read (at most one pull interval), and then
        // takes the command's own entries.
        let mut looked = true;
        if let (Some(plans), Some(scope)) = (self.plans.clone(), route.scope.clone()) {
            let source = crate::native_tools::RouteSource::opening(
                plans,
                &record.provider,
                &route.session,
                Some(&route.bind),
                scope,
            );
            looked = crate::native_tools::read_late_once(
                &self.ledger,
                &record.provider,
                Arc::new(source),
                std::time::Duration::from_millis(PULL_MS),
            )
            .await;
        }
        let stored = self
            .ledger
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .late_entries(&record.provider, &record.call_key)
            .unwrap_or_else(|error| {
                tracing::warn!(target: "runner", %error, "a command's stored results can't be read");
                looked = false;
                Vec::new()
            });
        let stored: Vec<Value> = stored
            .iter()
            .filter_map(|entry| serde_json::from_str(entry).ok())
            .collect();
        let received = self.now();
        let _guard = self.lock(session_ref).await;
        let Some(session) = self.session(session_ref)? else {
            return Ok(false);
        };
        if session.ended_reason.is_some() || session.expired_at.is_some() {
            return Ok(false);
        }
        let Some(mut latest): Option<Invocation> = self
            .store
            .snapshot(session_ref, |tx| tx.user_command_key(key))?
        else {
            return Ok(false);
        };
        if !latest.active() {
            return Ok(false);
        }
        let before = latest.clone();
        latest.apply_late(&stored, received);
        // Runner CONTRACT §9.10: stop pulling after an hour and say no result arrived. It does
        // not establish failure. The hour can pass in a sleep, with the result in the feed since
        // before it, so a pull that began after the hour comes first. One that couldn't read
        // the feed doesn't count, up to a limit: the provider may just be coming back.
        if latest.active()
            && began.saturating_sub(latest.started_ms) >= HOUR_MS
            && (looked || self.command_tasks.missed(session_ref, key))
        {
            latest.cutoff(looked, received);
        }
        if latest != before {
            self.store
                .write(session_ref, |tx| tx.put_user_command(&latest))?;
        }
        // A finished command's stored entries are no longer needed.
        if !latest.active() {
            if let Ok(mut ledger) = self.ledger.lock() {
                let _ = ledger.forget_late(&latest.provider, &latest.call_key);
            }
        }
        Ok(latest.active())
    }

    pub(super) async fn user_command(
        &self,
        binding: &Binding,
        params: &Value,
        deadline: tokio::time::Instant,
    ) -> Result<Value, Refusal> {
        let session_ref = request_session(binding, params)?;
        let command = string(params, "command")?;
        let input = string(params, "input")?;
        let invocation_id = string(params, "invocation_id")?;
        if input.len() > 4096 {
            return Err(Refusal::invalid("input"));
        }
        let guard = self.command_lock(&session_ref, deadline).await?;
        let session = self.owned(binding)?;
        let interactive = self.command_policy(&session_ref)?;
        if !interactive {
            return Err(Refusal::new(
                errors::NO_PERSON,
                "this session is not driven by a person",
                None,
            ));
        }
        self.expire_commands_if_needed(&session_ref)?;
        let record: Option<Invocation> = self
            .store
            .snapshot(&session_ref, |tx| tx.user_command(invocation_id))?;
        if let Some(mut record) = record {
            if let Some(flight) =
                self.command_tasks
                    .flight(&session_ref, invocation_id, &record.call_key)
            {
                drop(guard);
                return flight.wait(deadline).await;
            }
            if record.resolve_pending(self.now()) {
                self.store
                    .write(&session_ref, |tx| tx.put_user_command(&record))?;
            }
            return record.answer();
        }
        if super::recovery_reads::local_only() {
            // Return a recorded invocation without waiting for the native session.
            // A new one still needs normal admission before contacting a provider.
            return Err(super::recovery_reads::recovering());
        }
        let declared = session.as_ref().and_then(|s| {
            s.baseline
                .user_commands
                .iter()
                .find(|c| c.command.name == command)
        });
        let Some(declared) = declared else {
            return Err(Refusal::new(
                errors::UNKNOWN_USER_COMMAND,
                "command was not frozen in this session",
                Some(json!({"command":command})),
            ));
        };
        let session = session.as_ref().ok_or_else(|| {
            Refusal::new(
                errors::UNKNOWN_USER_COMMAND,
                "command was not frozen in this session",
                Some(json!({"command":command})),
            )
        })?;
        if session.ended_reason.is_some() {
            return Err(Refusal::new(
                errors::UNKNOWN_INVOCATION,
                "session ended",
                None,
            ));
        }
        let now = self.now();
        // Reserve before touching the network: a lost reply or restart must never
        // execute the person's action a second time. A retry gets this explicit
        // uncertainty if the provider's first answer could not be recorded.
        let call_key = format!("uc_{}", uuid::Uuid::new_v4().simple());
        let record = Invocation {
            invocation_id: invocation_id.into(),
            call_key,
            provider: declared.provider.clone(),
            first: None,
            latest: None,
            forwarded: false,
            progress: vec![],
            seen: VecDeque::new(),
            cursor: Value::Null,
            started_ms: now,
            next_pull_ms: now.saturating_add(PULL_MS),
            terminal_ms: None,
        };
        let move_activity = self
            .store
            .cuts
            .gate
            .enter_intake(&session_ref, crate::agent_data::freeze::Work::Write)?;
        self.store
            .write(&session_ref, |tx| tx.put_user_command(&record))?;
        let body = json!({"name":"user_command.invoke", "call_key":record.call_key,
            "invocation_id":invocation_id, "arguments":{"command":command,"input":input}});
        let route = CommandRoute::from(session);
        let (flight, completion) =
            self.command_tasks
                .reserve(&session_ref, invocation_id, record.call_key.clone());
        drop(guard);
        let runner = self
            .command_tasks
            .runner
            .upgrade()
            .ok_or_else(|| Refusal::transient("command runner unavailable"))?;
        let task = tokio::spawn(async move {
            let answer = runner
                .forward_command(&session_ref, route, record, body)
                .await;
            drop(move_activity);
            completion.finish(answer);
        });
        flight.track(&task);
        flight.wait(deadline).await
    }

    async fn forward_command(
        &self,
        session_ref: &str,
        route: CommandRoute,
        record: Invocation,
        body: Value,
    ) -> Result<Value, Refusal> {
        let answer = match self.open_command_route(&route, &record.provider).await {
            Err(error) => Err(error),
            Ok(opened) => {
                if let Err(error) = self
                    .record_command_forward(session_ref, &record.call_key)
                    .await
                {
                    let _ =
                        tokio::time::timeout(std::time::Duration::from_millis(250), opened.close())
                            .await;
                    return Err(error);
                }
                let answer = self.command_reply(&opened, body).await;
                #[cfg(feature = "runner-crash-hooks")]
                super::crash_hook::reached(
                    cortexkit_role_llm_runner::points::USER_COMMAND_FORWARDED,
                );
                answer
            }
        };
        let received = self.now();
        let _guard = self.lock(session_ref).await;
        let Some(session) = self.session(session_ref)? else {
            return Err(Refusal::new(
                errors::UNKNOWN_INVOCATION,
                "session ended",
                None,
            ));
        };
        if session.ended_reason.is_some() || session.expired_at.is_some() {
            return Err(Refusal::new(
                errors::UNKNOWN_INVOCATION,
                "session ended",
                None,
            ));
        }
        let Some(mut record): Option<Invocation> = self
            .store
            .snapshot(session_ref, |tx| tx.user_command_key(&record.call_key))?
        else {
            return Err(Refusal::new(
                errors::UNKNOWN_INVOCATION,
                "invocation is no longer held",
                None,
            ));
        };
        let before = record.clone();
        if let Ok(wire) = answer {
            if let Ok(reply) = serde_json::from_value::<UserCommandReply>(wire) {
                if reply.check().is_ok() {
                    record.started_ms = received;
                    record.next_pull_ms = received.saturating_add(PULL_MS);
                    record.terminal_ms = (reply.state != "accepted").then_some(received);
                    record.first = Some(reply.clone());
                    record.latest = Some(reply);
                }
            }
        }
        record.resolve_pending(received);
        if record != before {
            self.store
                .write(session_ref, |tx| tx.put_user_command(&record))?;
        }
        self.wake.notify_one();
        record.answer()
    }

    async fn record_command_forward(&self, session_ref: &str, key: &str) -> Result<(), Refusal> {
        let _guard = self.lock(session_ref).await;
        let Some(session) = self.session(session_ref)? else {
            return Err(Refusal::new(
                errors::UNKNOWN_INVOCATION,
                "session ended",
                None,
            ));
        };
        if session.ended_reason.is_some() || session.expired_at.is_some() {
            return Err(Refusal::new(
                errors::UNKNOWN_INVOCATION,
                "session ended",
                None,
            ));
        }
        let Some(mut record): Option<Invocation> = self
            .store
            .snapshot(session_ref, |tx| tx.user_command_key(key))?
        else {
            return Err(Refusal::new(
                errors::UNKNOWN_INVOCATION,
                "invocation is no longer held",
                None,
            ));
        };
        if record.first.is_some() || record.forwarded {
            return Err(Refusal::transient("command dispatch was already recorded"));
        }
        // Commit dispatch intent after route open, immediately before handing
        // the request to the transport. A crash at that network handoff is
        // uncertain; an open failure before it is known not to have forwarded.
        record.forwarded = true;
        self.store
            .write(session_ref, |tx| tx.put_user_command(&record))?;
        Ok(())
    }

    pub(super) async fn user_command_status(
        &self,
        binding: &Binding,
        params: &Value,
        deadline: tokio::time::Instant,
    ) -> Result<Value, Refusal> {
        let session_ref = request_session(binding, params)?;
        let key = string(params, "call_key")?;
        let guard = self.command_lock(&session_ref, deadline).await?;
        self.command_policy(&session_ref)?;
        if let Some(session) = self
            .owned(binding)?
            .filter(|_| !super::recovery_reads::local_only())
        {
            self.poll_user_commands(&session_ref, &session).await?;
        }
        self.expire_commands_if_needed(&session_ref)?;
        let record: Option<Invocation> = self
            .store
            .snapshot(&session_ref, |tx| tx.user_command_key(key))?;
        let mut record = record.ok_or_else(|| {
            Refusal::new(
                errors::UNKNOWN_INVOCATION,
                "invocation is not held by this session",
                None,
            )
        })?;
        if let Some(flight) = self
            .command_tasks
            .flight(&session_ref, &record.invocation_id, key)
        {
            drop(guard);
            flight.wait(deadline).await?;
            let _guard = self.command_lock(&session_ref, deadline).await?;
            let record: Option<Invocation> = self
                .store
                .snapshot(&session_ref, |tx| tx.user_command_key(key))?;
            return record
                .ok_or_else(|| {
                    Refusal::new(
                        errors::UNKNOWN_INVOCATION,
                        "invocation is no longer held",
                        None,
                    )
                })?
                .status();
        }
        if record.resolve_pending(self.now()) {
            self.store
                .write(&session_ref, |tx| tx.put_user_command(&record))?;
        }
        record.status()
    }

    async fn command_lock(
        &self,
        session_ref: &str,
        deadline: tokio::time::Instant,
    ) -> Result<super::session_lock::SessionGuard, Refusal> {
        tokio::time::timeout_at(deadline, self.lock(session_ref))
            .await
            .map_err(|_| Refusal::transient("command request deadline elapsed"))
    }

    fn command_policy(&self, session_ref: &str) -> Result<bool, Refusal> {
        self.store
            .snapshot(session_ref, |tx| tx.commands_interactive())?
            .ok_or_else(missing_policy)
    }

    async fn open_command_route(
        &self,
        session: &CommandRoute,
        module: &str,
    ) -> Result<Arc<dyn crate::native_tools::Route>, Refusal> {
        let provider = self
            .plans
            .clone()
            .ok_or_else(|| Refusal::transient("command provider unavailable"))?;
        let opened = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            provider.open(
                module,
                Some(&crate::native_tools::tool_bind_for(
                    &session.session,
                    Some(&session.bind),
                    module,
                )),
                session.scope.as_ref(),
            ),
        )
        .await
        .map_err(|_| Refusal::transient("command route timed out"))?
        .map_err(|_| Refusal::transient("command route unavailable"))?;
        Ok(opened.route)
    }

    async fn command_reply(
        &self,
        opened: &Arc<dyn crate::native_tools::Route>,
        body: Value,
    ) -> Result<Value, Refusal> {
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            opened.request(body, std::time::Duration::from_secs(2)),
        )
        .await;
        let _ = tokio::time::timeout(std::time::Duration::from_millis(250), opened.close()).await;
        let wire = result
            .map_err(|_| Refusal::transient("command reply timed out"))?
            .map_err(|outcome| match outcome {
                crate::native_tools::Outcome::ProviderError {
                    code,
                    message,
                    detail,
                } => Refusal::new(&code, &message, Some(detail)),
                _ => Refusal::transient("command request failed"),
            })?;
        Ok(wire.get("result").cloned().unwrap_or(wire))
    }
}
