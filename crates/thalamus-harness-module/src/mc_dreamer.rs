//! Claims Magic Context dream attempts for one parent session and drives their
//! hidden OpenCode children through the plugin. The module alone holds the MC
//! attempt credential: the plugin names an attempt only by entry and child ID,
//! and every MC call carries the credential from this module's own record.
//! Unfinished attempts survive restart only as retirement work, so a restarted
//! module stops and deletes the old child before it claims anything new.
mod journal;
pub mod wire;
use journal::Claim;
pub use journal::Journal;
use serde::Deserialize;
use serde_json::{json, Value};
use std::{collections::HashSet, sync::Arc, time::Duration};
use tokio::{sync::Mutex, time::Instant};

#[cfg(test)]
mod tests;
#[cfg(test)]
mod vectors;

/// Hidden children are titled with this prefix and the entry ID so a restarted
/// plugin can find and delete a child whose creation was never acknowledged.
pub const TITLE_PREFIX: &str = "thalamus-dreamer:";
const RPC_BUDGET: Duration = Duration::from_secs(3);
/// MC runs task tools synchronously against its own store; keep the wait well
/// inside the 15-second claim renewal window that heartbeats share this lock with.
const TOOL_BUDGET: Duration = Duration::from_secs(8);
/// Once an attempt is this far past its deadline, the module stops trying to
/// send MC the final cleanup acknowledgement. MC retires an unacknowledged
/// attempt itself after its deadline, so giving up only frees this session.
const ABANDON_AFTER_MS: i64 = 60_000;
/// MC stops counting a claimant declaration ten minutes after it was made. While
/// this claimant is still working for the session it re-declares well inside that.
const OWNERSHIP_RENEWAL_MS: i64 = 4 * 60_000;
/// The longest a session close or module shutdown waits to withdraw the
/// declaration. A slow or unreachable MC never delays either by more than this;
/// MC drops an unrenewed declaration on its own after ten minutes.
pub const WITHDRAW_BUDGET: Duration = Duration::from_secs(1);

/// Lifecycle acknowledgements the plugin sends on its check-in.
#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Event {
    /// The hidden child exists; it has not been prompted.
    Opened {
        entry_id: String,
        host_child_id: String,
    },
    /// Every child for this entry has been interrupted and deleted.
    Retired { entry_id: String },
}

/// Child progress the plugin reports while a started attempt runs. The module
/// numbers these for MC. There is no receipt report: receipts follow only from
/// MC's own tool answers.
#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Report {
    Step,
    Message {
        message_id: String,
        role: String,
        text: String,
    },
    Usage {
        message_id: String,
        usage: wire::Usage,
        completed: bool,
    },
    Complete {
        text: String,
        length_capped: bool,
    },
}

/// How the plugin names the attempt a report or tool call belongs to.
#[derive(Clone, Copy)]
pub struct Target<'a> {
    pub instance: &'a str,
    pub entry_id: &'a str,
    pub host_child_id: &'a str,
}

struct Active {
    claim: Claim,
    /// Absent after a restart: an old attempt is never run again.
    descriptor: Option<wire::Descriptor>,
    next_heartbeat_ms: i64,
    start_ready: bool,
    next_seq: u64,
    steps: u32,
    finalized: bool,
    completed: bool,
    stop_seen: bool,
    /// MC no longer knows this credential, so there is nothing left to acknowledge.
    mc_gone: bool,
    probed: bool,
}
impl Active {
    fn live(&self) -> bool {
        matches!(
            self.claim.state.as_str(),
            "claimed" | "opened" | "started" | "completing"
        )
    }
    fn retire(&mut self) {
        if self.live() {
            self.claim.state = "retiring".into();
        }
    }
}
/// Whether MC counts this session's claimant declaration. MC queues dream work
/// for a module claimant only while it does, so nothing is polled before MC
/// accepts the declaration or after it may have lapsed.
enum Ownership {
    /// Not declared yet, or MC could not be reached to declare.
    Undeclared,
    /// MC accepted the declaration; it is renewed at `renew_ms`.
    Declared { renew_ms: i64 },
    /// MC refused the declaration, a renewal failed, or the session closed.
    /// This session takes no more dream work.
    Retired,
}
struct State {
    ownership: Ownership,
    active: Option<Active>,
    next_poll_ms: i64,
    backoff_s: i64,
    host_instance: Option<String>,
    discarded: HashSet<String>,
}
pub struct Session {
    binding: String,
    native: String,
    route: Arc<crate::mc_relay::Session>,
    journal: Arc<Journal>,
    /// Identifies this claimant incarnation to MC; a restart always uses a new one.
    epoch: String,
    state: Mutex<State>,
}

fn refused(refusal: &str) -> Value {
    json!({"ok":false,"refusal":refusal})
}
fn now_ms() -> i64 {
    crate::now().0.min(i64::MAX as u64) as i64
}
/// MC model IDs are `provider/model`, where the model part may itself contain slashes.
fn model_valid(model: &str) -> bool {
    model
        .split_once('/')
        .is_some_and(|(provider, id)| !provider.is_empty() && !id.is_empty())
}

impl Session {
    pub fn new(
        binding: String,
        native: String,
        route: Arc<crate::mc_relay::Session>,
        journal: Arc<Journal>,
    ) -> Result<Arc<Self>, crate::Error> {
        // An unfinished attempt may still have a live hidden child, and its
        // credential may already be stale. Retire the child; never resume it.
        let active = journal
            .unfinished(&binding)?
            .map(|mut claim| -> Result<Active, crate::Error> {
                if claim.state != "draining" {
                    claim.state = "retiring".into();
                }
                journal.save(&binding, &claim)?;
                Ok(Active {
                    claim,
                    descriptor: None,
                    next_heartbeat_ms: 0,
                    start_ready: false,
                    next_seq: 1,
                    steps: 0,
                    finalized: false,
                    completed: false,
                    stop_seen: false,
                    mc_gone: false,
                    probed: false,
                })
            })
            .transpose()?;
        Ok(Arc::new(Self {
            binding,
            native,
            route,
            journal,
            epoch: uuid::Uuid::new_v4().to_string(),
            state: Mutex::new(State {
                ownership: Ownership::Undeclared,
                active,
                next_poll_ms: 0,
                backoff_s: 1,
                host_instance: None,
                discarded: HashSet::new(),
            }),
        }))
    }

    async fn rpc(&self, request: Value, budget: Duration) -> Result<wire::Response, crate::Error> {
        let reply = self.send(&request, budget).await?;
        Self::decode(&request, reply)
    }

    /// Sends one request. An error means Magic Context gave no answer at all (an
    /// unreachable route or a deadline), as opposed to a refusal or ERROR frame.
    async fn send(
        &self,
        request: &Value,
        budget: Duration,
    ) -> Result<crate::mc_relay::Reply, crate::Error> {
        let id = uuid::Uuid::new_v4().to_string();
        let bytes = wire::encode(request)?;
        Ok(self
            .route
            .request(&self.native, &id, bytes, Instant::now() + budget)
            .await
            .map_err(|_| "dreamer_route_unavailable")?)
    }

    fn decode(
        request: &Value,
        reply: crate::mc_relay::Reply,
    ) -> Result<wire::Response, crate::Error> {
        let method = request["method"].as_str().ok_or("dreamer_method_invalid")?;
        match reply {
            crate::mc_relay::Reply::Answer(bytes) => wire::decode(method, false, &bytes),
            crate::mc_relay::Reply::Module(bytes) => wire::decode(method, true, &bytes),
        }
    }

    /// Records why this session stopped asking for dream work in the route's
    /// relay diagnostics, next to the session's other MC failures.
    fn diagnose(&self, reason: &'static str) {
        self.route
            .diagnostics()
            .record(crate::mc_relay::Failure::new(reason));
    }

    /// Declares (or renews) this claimant. `None` means MC gave no answer;
    /// `Some(false)` means it answered without counting the declaration.
    async fn declare(&self) -> Option<bool> {
        let request = wire::ownership(Some(&wire::Claimant::declared()));
        let reply = self.send(&request, RPC_BUDGET).await.ok()?;
        Some(matches!(
            Self::decode(&request, reply),
            Ok(wire::Response::Ownership(answer))
                if answer.ok && answer.v == wire::VERSION && answer.claimant_declared
        ))
    }

    /// Sends `claimant: null`. Returns true when Magic Context answers the
    /// withdrawal with an `ok` ownership answer.
    async fn send_withdrawal(&self, budget: Duration) -> bool {
        matches!(
            self.rpc(wire::ownership(None), budget).await,
            Ok(wire::Response::Ownership(answer)) if answer.ok
        )
    }

    /// Stops asking MC for dream work and withdraws a declaration MC may still
    /// count. A withdrawal MC does not answer leaves the declaration to lapse.
    async fn retire_ownership(&self, state: &mut State, reason: &'static str) {
        let declared = matches!(state.ownership, Ownership::Declared { .. });
        state.ownership = Ownership::Retired;
        self.diagnose(reason);
        if declared && !self.send_withdrawal(RPC_BUDGET).await {
            self.diagnose("dreamer_withdraw_failed");
        }
    }

    /// Renews an accepted declaration once it is due. Renewal continues while an
    /// attempt runs, so MC keeps publishing to this claimant throughout. A renewal
    /// MC does not accept retires the claimant: its declaration may have lapsed.
    async fn renew_ownership(&self, state: &mut State, now_ms: i64) {
        let Ownership::Declared { renew_ms } = state.ownership else {
            return;
        };
        if now_ms < renew_ms {
            return;
        }
        if self.declare().await == Some(true) {
            state.ownership = Ownership::Declared {
                renew_ms: now_ms.saturating_add(OWNERSHIP_RENEWAL_MS),
            };
        } else {
            self.retire_ownership(state, "dreamer_ownership_lapsed")
                .await;
        }
    }

    /// Withdraws this session's declaration before its MC route closes. Waits at
    /// most [`WITHDRAW_BUDGET`], including the wait for a check-in in progress.
    pub async fn withdraw(&self) {
        let withdrawn = tokio::time::timeout(WITHDRAW_BUDGET, async {
            let mut state = self.state.lock().await;
            let declared = matches!(state.ownership, Ownership::Declared { .. });
            state.ownership = Ownership::Retired;
            !declared || self.send_withdrawal(WITHDRAW_BUDGET).await
        })
        .await;
        if !matches!(withdrawn, Ok(true)) {
            self.diagnose("dreamer_withdraw_failed");
        }
    }

    fn save(&self, claim: &Claim) -> Result<(), crate::Error> {
        self.journal.save(&self.binding, claim)
    }

    fn title(entry_id: &str) -> String {
        format!("{TITLE_PREFIX}{entry_id}")
    }

    fn command(&self, active: &Active) -> Value {
        let claim = &active.claim;
        let entry = &claim.credential.entry_id;
        match claim.state.as_str() {
            "claimed" => json!({
                "kind":"open","entry_id":entry,"title":Self::title(entry),
                "parent_session_id":self.native,
                "directory":active.descriptor.as_ref().map(|d| &d.directory),
            }),
            "opened" => json!({"kind":"hold","entry_id":entry,"host_child_id":claim.host_child}),
            "started" | "completing" => {
                json!({"kind":"running","entry_id":entry,"host_child_id":claim.host_child})
            }
            "retiring" => json!({
                "kind":"retire","entry_id":entry,"host_child_id":claim.host_child,
                "title":Self::title(entry),"session_id":self.native,
            }),
            _ => json!({"kind":"wait"}),
        }
    }

    /// The prompt is handed out exactly once, after MC sets `start` and after the
    /// started state is durable, so an uncertain delivery is never resent.
    fn start_command(active: &Active, descriptor: &wire::Descriptor) -> Value {
        json!({
            "kind":"start","entry_id":active.claim.credential.entry_id,
            "host_child_id":active.claim.host_child,
            "attempt":{
                "system":descriptor.system,"prompt":descriptor.prompt,"model":descriptor.model,
                "allowed_tools":descriptor.allowed_tools,"max_steps":descriptor.max_steps,
                "token_budget":descriptor.token_budget,"deadline_ms":descriptor.deadline_ms,
            },
        })
    }

    fn apply_control(
        active: &mut Active,
        response: Result<wire::Response, crate::Error>,
        now_ms: i64,
    ) {
        match response {
            Ok(wire::Response::Control(control)) => {
                if let Some(deadline) = control.claim_deadline_ms {
                    active.claim.claim_deadline_ms = deadline;
                }
                let interval = control.heartbeat_interval_ms.clamp(1, 60_000) as i64;
                // Poll faster while waiting for MC to admit the prompt.
                let interval = if active.claim.state == "opened" {
                    interval.min(1_000)
                } else {
                    interval
                };
                active.next_heartbeat_ms = now_ms.saturating_add(interval);
                if control.stop || control.retire {
                    active.stop_seen = true;
                    active.retire();
                } else if control.start {
                    active.start_ready = true;
                }
            }
            Ok(wire::Response::Refused { refusal, .. }) => {
                active.mc_gone = ["not_found", "stale_attempt", "not_claimed"]
                    .iter()
                    .any(|r| refusal.is(r));
                active.retire();
            }
            // A transport or store failure does not revoke the claim, but a
            // claimant that cannot renew must stop by its last confirmed deadline.
            Err(_) | Ok(wire::Response::Error(_)) => {
                active.next_heartbeat_ms = now_ms.saturating_add(1_000);
                if now_ms >= active.claim.claim_deadline_ms {
                    active.retire();
                }
            }
            Ok(_) => active.retire(),
        }
    }

    pub async fn check_in_from(
        &self,
        instance: &str,
        event: Option<Event>,
    ) -> Result<Value, crate::Error> {
        self.check_in_at(instance, event, now_ms()).await
    }

    pub(crate) async fn check_in_at(
        &self,
        instance: &str,
        event: Option<Event>,
        now_ms: i64,
    ) -> Result<Value, crate::Error> {
        let mut state = self.state.lock().await;
        if state
            .host_instance
            .as_deref()
            .is_some_and(|old| old != instance)
        {
            // A new plugin process cannot be running the old child's prompt loop.
            if let Some(active) = &mut state.active {
                active.retire();
                self.save(&active.claim)?;
            }
        }
        state.host_instance = Some(instance.into());
        self.renew_ownership(&mut state, now_ms).await;
        if let Some(active) = state.active.as_mut() {
            let credential = active.claim.credential.clone();
            match event {
                Some(Event::Opened {
                    entry_id,
                    host_child_id,
                }) if entry_id == credential.entry_id
                    && wire::identity_valid(&host_child_id)
                    && (active.claim.state == "claimed" || active.claim.host_child.is_none()) =>
                {
                    let late = active.claim.state != "claimed";
                    active.claim.host_child = Some(host_child_id.clone());
                    if !late {
                        active.claim.state = "opened".into();
                    }
                    // Durable before MC learns of the child, so a crash here still retires it.
                    self.save(&active.claim)?;
                    let response = self
                        .rpc(wire::opened(&credential, &host_child_id), RPC_BUDGET)
                        .await;
                    if !late {
                        Self::apply_control(active, response, now_ms);
                    }
                }
                Some(Event::Retired { entry_id })
                    if entry_id == credential.entry_id && active.claim.state != "draining" =>
                {
                    active.claim.state = "draining".into();
                    self.save(&active.claim)?;
                }
                _ => {}
            }
            if active.live() && active.claim.state != "claimed" {
                if now_ms >= active.claim.deadline_ms {
                    active.retire();
                } else if now_ms >= active.next_heartbeat_ms {
                    let response = self.rpc(wire::heartbeat(&credential), RPC_BUDGET).await;
                    Self::apply_control(active, response, now_ms);
                }
            } else if active.claim.state == "claimed" && now_ms >= active.claim.deadline_ms {
                active.retire();
            }
            if active.claim.state == "draining" && self.drain(active, now_ms).await? {
                state.active = None;
                state.next_poll_ms = now_ms.saturating_add(1_000);
                return Ok(json!({"kind":"wait"}));
            }
            if active.claim.state == "opened" && active.start_ready {
                if let Some(descriptor) = &active.descriptor {
                    active.claim.started = true;
                    active.claim.state = "started".into();
                    self.save(&active.claim)?;
                    return Ok(Self::start_command(active, descriptor));
                }
            }
            self.save(&active.claim)?;
            return Ok(self.command(active));
        }
        self.poll(&mut state, now_ms).await
    }

    /// Acknowledges a retired child to MC. Returns true once nothing remains to
    /// acknowledge, so the session may claim again.
    async fn drain(&self, active: &mut Active, now_ms: i64) -> Result<bool, crate::Error> {
        let credential = active.claim.credential.clone();
        let finish = |active: &mut Active| -> Result<bool, crate::Error> {
            active.claim.state = "cleaned".into();
            self.save(&active.claim)?;
            Ok(true)
        };
        if active.mc_gone || now_ms >= active.claim.deadline_ms.saturating_add(ABANDON_AFTER_MS) {
            return finish(active);
        }
        if !active.claim.started {
            match self.rpc(wire::unavailable(&credential), RPC_BUDGET).await {
                Ok(wire::Response::Ack { .. }) => return finish(active),
                Ok(wire::Response::Refused { refusal, .. }) if refusal.is("already_started") => {
                    active.claim.started = true;
                    self.save(&active.claim)?;
                }
                Ok(wire::Response::Refused { .. }) => return finish(active),
                _ => return Ok(false),
            }
        }
        if !active.stop_seen {
            // Heartbeats renew a live claim, so after a retired child they are sent
            // only when MC should already have stopped: right after a completion, or
            // once the last renewed claim deadline has passed.
            let due = if active.completed && !active.probed {
                true
            } else {
                now_ms >= active.claim.claim_deadline_ms && now_ms >= active.next_heartbeat_ms
            };
            if !due {
                return Ok(false);
            }
            active.probed = true;
            match self.rpc(wire::heartbeat(&credential), RPC_BUDGET).await {
                Ok(wire::Response::Control(control)) => {
                    if let Some(deadline) = control.claim_deadline_ms {
                        active.claim.claim_deadline_ms = deadline;
                    }
                    active.next_heartbeat_ms = now_ms.saturating_add(1_000);
                    active.stop_seen = control.stop;
                    self.save(&active.claim)?;
                }
                Ok(wire::Response::Refused { .. }) => return finish(active),
                _ => {
                    active.next_heartbeat_ms = now_ms.saturating_add(1_000);
                    return Ok(false);
                }
            }
            if !active.stop_seen {
                return Ok(false);
            }
        }
        match self
            .rpc(wire::cleanup(&credential, true, true), RPC_BUDGET)
            .await
        {
            Ok(wire::Response::Ack { .. }) => finish(active),
            Ok(wire::Response::Refused { refusal, .. }) if refusal.is("stop_required") => {
                active.stop_seen = false;
                Ok(false)
            }
            Ok(wire::Response::Refused { .. }) => finish(active),
            _ => Ok(false),
        }
    }

    fn supported(
        &self,
        descriptor: &wire::Descriptor,
        control: &wire::Control,
        now_ms: i64,
    ) -> bool {
        descriptor.parent_session_id == self.native
            && descriptor.scope.session == self.native
            && self.route.accepts_root(&descriptor.directory)
            && descriptor
                .allowed_tools
                .iter()
                .all(|tool| wire::SUPPORTED_TOOLS.contains(&tool.as_str()))
            && descriptor.max_steps > 0
            && descriptor
                .model
                .as_ref()
                .is_some_and(|m| model_valid(&m.model))
            && descriptor.deadline_ms > now_ms
            && descriptor.prompt.len() + descriptor.system.len() <= wire::MAX_BYTES
            && wire::identity_valid(&descriptor.child_id)
            && control.ok
            && !control.start
            && !control.stop
    }

    async fn poll(&self, state: &mut State, now_ms: i64) -> Result<Value, crate::Error> {
        if now_ms < state.next_poll_ms {
            return Ok(json!({"kind":"wait"}));
        }
        state.next_poll_ms = now_ms.saturating_add(state.backoff_s * 1_000);
        state.backoff_s = (state.backoff_s * 2).min(10);
        match state.ownership {
            Ownership::Retired => return Ok(json!({"kind":"wait"})),
            Ownership::Declared { .. } => {}
            // MC publishes dream work to this claimant only after accepting its
            // declaration. Unreachable MC is retried on the poll backoff above; a
            // refusal means no dream work for this session.
            Ownership::Undeclared => match self.declare().await {
                Some(true) => {
                    state.ownership = Ownership::Declared {
                        renew_ms: now_ms.saturating_add(OWNERSHIP_RENEWAL_MS),
                    }
                }
                Some(false) => {
                    self.retire_ownership(state, "dreamer_ownership_refused")
                        .await;
                    return Ok(json!({"kind":"wait"}));
                }
                None => return Ok(json!({"kind":"wait"})),
            },
        }
        let wire::Response::Pending { entries, .. } = self.rpc(wire::pending(), RPC_BUDGET).await?
        else {
            return Ok(json!({"kind":"wait"}));
        };
        let Some(entry) = entries.iter().take(64).find(|e| {
            wire::identity_valid(&e.entry_id)
                && !state.discarded.contains(&e.entry_id)
                && e.deadline_ms > now_ms.saturating_add(5_000)
        }) else {
            return Ok(json!({"kind":"wait"}));
        };
        let entry_id = entry.entry_id.clone();
        let response = self
            .rpc(
                wire::claim(&entry_id, &self.epoch, &wire::Capabilities::declared()),
                RPC_BUDGET,
            )
            .await?;
        let wire::Response::Claim {
            entry_id: claimed,
            token,
            descriptor,
            control,
            ..
        } = response
        else {
            // `already_claimed` loses a race; `unavailable` and others end this entry for us.
            if !matches!(&response, wire::Response::Refused { refusal, .. } if refusal.is("already_claimed"))
            {
                state.discarded.insert(entry_id);
            }
            return Ok(json!({"kind":"wait"}));
        };
        state.discarded.insert(entry_id.clone());
        if claimed != entry_id || !wire::identity_valid(&token) {
            return Err("dreamer_claim_invalid".into());
        }
        let credential = wire::Credential {
            entry_id,
            token,
            child_id: descriptor.child_id.clone(),
            claimant_epoch: self.epoch.clone(),
        };
        if !self.supported(&descriptor, &control, now_ms) {
            // No child exists yet, so the unissued attempt can be returned at once.
            let _ = self.rpc(wire::unavailable(&credential), RPC_BUDGET).await;
            return Ok(json!({"kind":"wait"}));
        }
        let claim = Claim {
            credential,
            host_child: None,
            state: "claimed".into(),
            started: false,
            deadline_ms: descriptor.deadline_ms,
            claim_deadline_ms: control
                .claim_deadline_ms
                .unwrap_or(descriptor.deadline_ms)
                .min(descriptor.deadline_ms),
        };
        self.save(&claim)?;
        let active = Active {
            claim,
            descriptor: Some(*descriptor),
            next_heartbeat_ms: now_ms
                .saturating_add(control.heartbeat_interval_ms.clamp(1, 60_000) as i64),
            start_ready: false,
            next_seq: 1,
            steps: 0,
            finalized: false,
            completed: false,
            stop_seen: false,
            mc_gone: false,
            probed: false,
        };
        let command = self.command(&active);
        state.active = Some(active);
        state.backoff_s = 1;
        Ok(command)
    }

    /// The plugin identifies an attempt only by its entry, its hidden child and
    /// its own process instance; all three must match the running attempt.
    fn authorized<'a>(state: &'a mut State, target: Target<'_>) -> Option<&'a mut Active> {
        let current = state.host_instance.as_deref() == Some(target.instance);
        state.active.as_mut().filter(|active| {
            current
                && active.claim.credential.entry_id == target.entry_id
                && active.claim.host_child.as_deref() == Some(target.host_child_id)
                && active.claim.state == "started"
                && active.descriptor.is_some()
        })
    }

    async fn send_event(
        &self,
        active: &mut Active,
        event: &wire::Event,
    ) -> Result<wire::Response, crate::Error> {
        let seq = active.next_seq;
        let response = self
            .rpc(
                wire::event(&active.claim.credential, seq, event),
                RPC_BUDGET,
            )
            .await;
        if matches!(response, Ok(wire::Response::Event { .. })) {
            active.next_seq += 1;
        }
        response
    }

    pub async fn report(&self, target: Target<'_>, report: Report) -> Result<Value, crate::Error> {
        self.report_at(target, report, now_ms()).await
    }

    pub(crate) async fn report_at(
        &self,
        target: Target<'_>,
        report: Report,
        now_ms: i64,
    ) -> Result<Value, crate::Error> {
        let mut state = self.state.lock().await;
        let Some(active) = Self::authorized(&mut state, target) else {
            return Ok(refused("stale_attempt"));
        };
        let max_steps = active.descriptor.as_ref().map_or(0, |d| d.max_steps);
        if now_ms >= active.claim.deadline_ms {
            active.retire();
            self.save(&active.claim)?;
            return Ok(refused("deadline"));
        }
        let event = match report {
            Report::Step => {
                // MC also counts steps; this cap holds even if MC's would not.
                if active.steps >= max_steps {
                    active.retire();
                    self.save(&active.claim)?;
                    return Ok(refused("step_budget"));
                }
                wire::Event::Step
            }
            Report::Message {
                message_id,
                role,
                text,
            } => wire::Event::Message {
                message_id,
                role,
                text,
            },
            Report::Usage {
                message_id,
                usage,
                completed,
            } => wire::Event::Usage {
                message_id,
                usage,
                completed,
            },
            Report::Complete {
                text,
                length_capped,
            } => wire::Event::Complete {
                text,
                length_capped,
            },
        };
        let reply = match self.send_event(active, &event).await {
            Ok(wire::Response::Event { budget_action, .. }) => {
                match event {
                    wire::Event::Step => active.steps += 1,
                    wire::Event::Complete { .. } => {
                        active.completed = true;
                        active.claim.state = "completing".into();
                    }
                    _ => {}
                }
                match budget_action {
                    Some(wire::BudgetAction::Stop) => active.retire(),
                    Some(wire::BudgetAction::Finalize) => active.finalized = true,
                    _ => {}
                }
                let mut reply = json!({"ok":true});
                if let Some(action) = budget_action {
                    reply["budget_action"] = serde_json::to_value(action)?;
                }
                reply
            }
            Ok(wire::Response::Refused { refusal, .. }) => {
                active.mc_gone = refusal.is("not_found") || refusal.is("stale_attempt");
                active.retire();
                refused(&refusal.0)
            }
            // Delivery is uncertain; stop rather than risk a conflicting replay.
            _ => {
                active.retire();
                refused("dreamer_route_unavailable")
            }
        };
        self.save(&active.claim)?;
        Ok(reply)
    }

    pub async fn tool(
        &self,
        target: Target<'_>,
        call_id: &str,
        tool: &str,
        arguments: &Value,
    ) -> Result<Value, crate::Error> {
        self.tool_at(target, call_id, tool, arguments, now_ms())
            .await
    }

    pub(crate) async fn tool_at(
        &self,
        target: Target<'_>,
        call_id: &str,
        tool: &str,
        arguments: &Value,
        now_ms: i64,
    ) -> Result<Value, crate::Error> {
        let mut state = self.state.lock().await;
        let Some(active) = Self::authorized(&mut state, target) else {
            return Ok(refused("stale_attempt"));
        };
        if !wire::identity_valid(call_id) || !arguments.is_object() {
            return Ok(refused("invalid_arguments"));
        }
        // Only a tool both named by this attempt's descriptor and routable by this
        // claimant reaches MC. Model arguments never widen that set.
        let admitted = active
            .descriptor
            .as_ref()
            .is_some_and(|d| d.allowed_tools.iter().any(|t| t == tool))
            && wire::SUPPORTED_TOOLS.contains(&tool);
        if !admitted {
            return Ok(refused("tool_not_admitted"));
        }
        if active.finalized {
            return Ok(refused("token_budget"));
        }
        if now_ms >= active.claim.deadline_ms {
            active.retire();
            self.save(&active.claim)?;
            return Ok(refused("deadline"));
        }
        let credential = active.claim.credential.clone();
        let response = self
            .rpc(
                wire::tool(&credential, call_id, tool, arguments),
                TOOL_BUDGET,
            )
            .await;
        let reply = match response {
            Ok(wire::Response::Tool {
                output, receipt, ..
            }) => {
                if receipt.is_some() {
                    let event = wire::Event::Receipt {
                        call_id: call_id.to_owned(),
                    };
                    if !matches!(
                        self.send_event(active, &event).await,
                        Ok(wire::Response::Event { .. })
                    ) {
                        active.retire();
                    }
                }
                json!({"ok":true,"output":output})
            }
            Ok(wire::Response::Refused { refusal, .. }) => {
                // These leave the attempt usable; every other refusal stops it.
                if !["tool_not_admitted", "call_conflict", "invalid_arguments"]
                    .iter()
                    .any(|r| refusal.is(r))
                {
                    active.mc_gone = refusal.is("not_found") || refusal.is("stale_attempt");
                    active.retire();
                }
                refused(&refusal.0)
            }
            // The effect may or may not have applied; never retry it from here.
            _ => {
                active.retire();
                refused("dreamer_route_unavailable")
            }
        };
        self.save(&active.claim)?;
        Ok(reply)
    }
}
