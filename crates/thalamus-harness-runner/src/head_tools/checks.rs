//! The `pre_tool` hooks of a plan tool call, between the checks that admit the call and the
//! record that says it goes out.
//!
//! The hooks run on a task of their own. A provider may take half a minute for each, and the
//! host's request has to be answered within its slice meanwhile. The call is claimed the whole
//! time, so a repeated request joins the running hooks. Nothing about the call is stored until
//! the hooks are done: a module that stops before that asks them again, and one that stops
//! after finds what they decided in the call's record.
use super::durable::{cut_by_restart, forget_keyed_answer, KeyedEntry};
use super::loops::Ticket;
use super::*;
use crate::native_tools::result_intake::{Format, Policy};
use crate::runner::pre_tool::{refusal_result, Asked, Checked, ToolHooks, UNAVAILABLE};
use crate::runner::store::pre_tool::{Change, PreTool};
use crate::runner::store::tool_call_records::{CallState, ToolCallRecord};
use crate::runner::{CallAnswer, NewCall, ResultJoin};
use tokio::sync::watch;
use tokio::time::Instant;

/// How often a call whose hooks are out looks whether its turn was stopped. A hook usually
/// answers sooner than this.
const STOP_LOOK: Duration = Duration::from_millis(250);

/// How long the hooks of a call have been out, before it was sent and after its tool
/// answered.
#[derive(Clone, Default)]
pub(super) struct HookTimes {
    pub before: Arc<CheckTime>,
    pub after: Arc<CheckTime>,
}

/// How long a call's hooks have been out.
#[derive(Default)]
pub(crate) struct CheckTime(Mutex<Clock>);

#[derive(Default)]
struct Clock {
    since: Option<Instant>,
    spent: Duration,
}

impl CheckTime {
    /// Count from now until the returned guard is dropped.
    pub(crate) fn begin(self: &Arc<Self>) -> Checking {
        self.0.lock().unwrap().since = Some(Instant::now());
        Checking(self.clone())
    }

    pub(super) fn running(&self) -> bool {
        self.0.lock().unwrap().since.is_some()
    }

    fn spent(&self) -> Duration {
        let clock = self.0.lock().unwrap();
        clock.spent + clock.since.map(|since| since.elapsed()).unwrap_or_default()
    }
}

pub(crate) struct Checking(Arc<CheckTime>);

impl Drop for Checking {
    fn drop(&mut self) {
        let mut clock = self.0 .0.lock().unwrap();
        if let Some(since) = clock.since.take() {
            clock.spent += since.elapsed();
        }
    }
}

/// A keyed call that was claimed, with what sending or refusing it needs.
pub(super) struct Starting {
    pub target: NoticeTarget,
    pub reference: String,
    pub session: String,
    /// The model's id for the call.
    pub call: String,
    pub key: String,
    /// The host's request, with the arguments the model wrote.
    pub value: Value,
    pub args_digest: String,
    pub slot: Option<ResultJoin>,
    pub settled: watch::Sender<Option<Value>>,
    pub answer: watch::Receiver<Option<Value>>,
    pub cancelled: Arc<Mutex<bool>>,
    pub hook_times: HookTimes,
    /// Keeps the session from moving until the call's record supplies the reason.
    pub activity: crate::agent_data::freeze::Activity,
}

impl Starting {
    pub(super) fn map_key(&self) -> (String, String) {
        (self.reference.clone(), self.key.clone())
    }

    /// The part of the key before the call's id: the step that made the call.
    pub(super) fn step(&self) -> Option<&str> {
        self.key.strip_suffix(&self.call)?.strip_suffix('/')
    }

    /// The host's reply that made the call. Pi's call key prefixes the reply id with the
    /// native session; OpenCode's starts with the reply id itself.
    pub(super) fn reply(&self) -> Option<&str> {
        self.step().map(|step| {
            step.strip_prefix(&self.session)
                .and_then(|tail| tail.strip_prefix('/'))
                .unwrap_or(step)
        })
    }
}

/// What a call's hooks and its turn made of it.
enum Decided {
    Send {
        input: Value,
        changes: Vec<Change>,
    },
    Refuse {
        reason: &'static str,
        text: String,
        changes: Vec<Change>,
    },
    /// Its turn was stopped, and the call ends with this answer.
    Stopped(Value),
}

/// The answer of a call whose turn was stopped before the call was sent.
pub(super) fn turn_stopped() -> Value {
    json!({"result": Outcome::ProviderError {
        code: "call_not_run".into(),
        message: "The turn was stopped before the call ran.".into(),
        detail: Value::Null,
    }})
}

impl HeadTools {
    /// How long the hooks of call `key` have been out, before and after its tool ran. The time
    /// isn't the tool's, so a host that ends a call at the tool's limit adds it.
    pub fn check_time(&self, reference: &str, key: &str) -> Duration {
        let map_key = (reference.to_owned(), key.to_owned());
        self.keyed
            .lock()
            .unwrap()
            .get(&map_key)
            .map(|entry: &KeyedEntry| {
                entry.hook_times.before.spent() + entry.hook_times.after.spent()
            })
            .unwrap_or_default()
    }

    /// The answer of a call whose turn is over or being stopped, or `None` while it goes on.
    /// `run` is the run the call was made in.
    fn stop_answer(
        &self,
        reference: &str,
        run: Option<&str>,
        cancelled: &Mutex<bool>,
    ) -> Option<Value> {
        if *cancelled.lock().unwrap() {
            return Some(turn_stopped());
        }
        // An answer without a result says only that the store couldn't be read now.
        let interrupted = self.interrupt_tool_answer(reference);
        if let Some(reply) = interrupted.filter(|reply| reply["result"].is_object()) {
            return Some(reply);
        }
        run.is_some_and(|run| self.runner.run_stopping(reference, run))
            .then(turn_stopped)
    }

    async fn stopped(&self, reference: &str, run: Option<&str>, cancelled: &Mutex<bool>) -> Value {
        loop {
            if let Some(reply) = self.stop_answer(reference, run, cancelled) {
                return reply;
            }
            tokio::time::sleep(STOP_LOOK).await;
        }
    }

    /// Ask the call's hooks, until they have answered or the call's turn is stopped.
    async fn decide(
        &self,
        reference: &str,
        hooks: &ToolHooks,
        asked: Asked<'_>,
        args: &Value,
        cancelled: &Mutex<bool>,
    ) -> Decided {
        let run = self.runner.active_run_id(reference);
        let checked = tokio::select! {
            biased;
            reply = self.stopped(reference, run.as_deref(), cancelled) => {
                return Decided::Stopped(reply);
            }
            checked = self.runner.check_tool_call(hooks, asked, args.clone()) => checked,
        };
        // The last hook may have answered just after the stop.
        if let Some(reply) = self.stop_answer(reference, run.as_deref(), cancelled) {
            return Decided::Stopped(reply);
        }
        match checked {
            Checked::Send { input, changes } => Decided::Send { input, changes },
            Checked::Refuse {
                reason,
                text,
                changes,
            } => Decided::Refuse {
                reason,
                text,
                changes,
            },
        }
    }

    /// Run the hooks of a claimed call apart from the request that asked for it, then send or
    /// refuse the call.
    pub(super) fn check_keyed(
        self: &Arc<Self>,
        starting: Starting,
        lane: Arc<Lane>,
        tool: String,
        hooks: Box<ToolHooks>,
        loop_ticket: Option<Ticket>,
    ) {
        // Counted from here, so that a request waiting on the claim sees the hooks out.
        let checking = starting.hook_times.before.begin();
        let tools = self.clone();
        tokio::spawn(async move {
            tools
                .checked_keyed(starting, lane, tool, hooks, loop_ticket)
                .await;
            // Only now does the call's record, or its answer, say what became of it.
            drop(checking);
        });
    }

    async fn checked_keyed(
        self: &Arc<Self>,
        starting: Starting,
        lane: Arc<Lane>,
        tool: String,
        hooks: Box<ToolHooks>,
        loop_ticket: Option<Ticket>,
    ) {
        let reference = starting.reference.clone();
        let args = &starting.value["args"];
        let schema = lane.input_schema(&tool);
        let asked = Asked {
            step_id: starting.reply().unwrap_or(&starting.call),
            tool: &tool,
            tool_call_id: &starting.call,
            call_key: Some(&starting.key),
            schema: schema.as_ref(),
        };
        let decided = self
            .decide(&reference, &hooks, asked, args, &starting.cancelled)
            .await;
        if let Decided::Stopped(reply) = decided {
            // The claim keeps the answer: a repeated request must not start the call again.
            self.runner.plan_call_cancelled(&reference, &starting.key);
            let map_key = starting.map_key();
            let _ = starting.settled.send(Some(reply));
            forget_keyed_answer(self.keyed.clone(), map_key, starting.settled);
            return;
        }
        // The hooks may have taken a while: the session, its plan and its providers are looked
        // at again. In particular, a hook that failed because this module is being replaced
        // refuses nothing: the host asks again, and the next instance asks the hooks.
        let (lane, tool, handle, record) = match self
            .admit(&reference, &starting.session, &starting.value)
            .await
        {
            Ok(Admitted::Run {
                lane,
                tool,
                handle,
                record,
                ..
            }) => (lane, tool, handle, record),
            Ok(Admitted::Answer(reply)) => return self.end_unsent(starting, Some(reply)),
            Err(crate::runner::steps::RECOVERING) => return self.end_unsent(starting, None),
            Err(reason) => {
                let reply = json!({"accepted": false, "reason": reason});
                return self.end_unsent(starting, Some(reply));
            }
        };
        match decided {
            Decided::Send { input, changes } => {
                let checked = CheckedCall {
                    input,
                    changes,
                    loop_ticket,
                };
                // The answer reaches the waiting request through the claim.
                let _ = self
                    .send_new(starting, lane, tool, handle, &record, Some(checked))
                    .await;
            }
            Decided::Refuse { reason, .. }
                if reason == UNAVAILABLE && self.runner.daemon_upgrade.stopping() =>
            {
                self.end_unsent(starting, Some(cut_by_restart()));
            }
            Decided::Refuse {
                reason,
                text,
                changes,
            } => self.refuse_keyed(starting, &lane, tool, (reason, text, changes), loop_ticket),
            Decided::Stopped(_) => unreachable!("answered above"),
        }
    }

    /// The claimed call isn't sent. Requests waiting on it get `reply`, or start it again when
    /// there is none.
    fn end_unsent(&self, starting: Starting, reply: Option<Value>) {
        self.unclaim_keyed(
            &starting.map_key(),
            starting.settled,
            &starting.answer,
            reply,
        );
    }

    /// The error result of a call that its hooks refused, as the call's record keeps it.
    fn refused_answer(
        &self,
        reference: &str,
        (reason, text): (&str, &str),
        loop_ticket: Option<Ticket>,
    ) -> (
        Value,
        Option<cortexkit_role_llm_runner::tool_result_limit::ResultCut>,
    ) {
        let settings = self.runner.cut_settings(reference);
        let mut result = refusal_result(text);
        // Kept with the call's record. A host gets only the text.
        result["errorCode"] = json!(reason);
        // The runner's own words: no tool ran, so there is nothing for a `post_tool` hook.
        let intake = Policy::with(Format::Legacy, settings).runner_made(result);
        let mut outcome = intake.recorded();
        if let Some(ticket) = loop_ticket {
            ticket.answered_within(&mut outcome, |noted| settings.host_passes(noted));
        }
        (outcome, intake.cut)
    }

    /// Record that the call was refused, with its error result, and answer it. No dispatch is
    /// recorded: no provider has the call.
    fn refuse_keyed(
        &self,
        starting: Starting,
        lane: &Lane,
        tool: String,
        (reason, text, changes): (&str, String, Vec<Change>),
        loop_ticket: Option<Ticket>,
    ) {
        let args = &starting.value["args"];
        let Some(facts) = lane.dispatch_facts(&tool, args) else {
            let reply = json!({"result": crate::native_tools::tool_routes::not_selected()});
            return self.end_unsent(starting, Some(reply));
        };
        let (outcome, cut) = self.refused_answer(&starting.reference, (reason, &text), loop_ticket);
        let record = ToolCallRecord {
            call_key: starting.key.clone(),
            tool_call_id: starting.call.clone(),
            incarnation: self.incarnation.clone(),
            provider: facts.module_id,
            tool_route: None,
            tool,
            schema_pin: facts.schema_pin,
            args_digest: starting.args_digest.clone(),
            args: None,
            execution_mode: None,
            scope: serde_json::to_string(&facts.scope).expect("a scope is JSON"),
            deadline_at: crate::now().0,
            state: CallState::Dispatched,
            outcome: None,
            provider_key: starting.key.clone(),
            dispatches: 1,
            withdrawal: None,
            pre_tool: Some(PreTool {
                args: None,
                changes,
                refused: Some(reason.to_owned()),
            }),
        };
        let recorded = self.runner.record_refused_tool_call(
            &starting.reference,
            &record,
            starting.reply(),
            starting.slot.as_ref(),
            CallAnswer {
                outcome: &outcome,
                cut,
                hooked: None,
            },
        );
        match recorded {
            Ok(NewCall::Recorded(dispatch)) => {
                let map_key = starting.map_key();
                let _ = starting.settled.send(Some(json!({"result": outcome})));
                dispatch.finished(true, false);
                forget_keyed_answer(self.keyed.clone(), map_key, starting.settled);
            }
            Ok(NewCall::AlreadyRecorded) => self.end_unsent(starting, None),
            Ok(NewCall::CutByRestart) => self.end_unsent(starting, Some(cut_by_restart())),
            Err(_) => {
                let reply = json!({"accepted": false, "reason": "shim_unavailable"});
                self.end_unsent(starting, Some(reply));
            }
        }
    }

    /// Run the hooks of a call the host gave no durable key, then send or refuse it. Nothing of
    /// such a call is stored.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn check_unkeyed(
        self: &Arc<Self>,
        starting: Unkeyed,
        lane: Arc<Lane>,
        tool: String,
        handle: thalamus_harness::contract::SessionHandle,
        hooks: Box<ToolHooks>,
        record: Box<SessionRecord>,
        loop_ticket: Option<Ticket>,
    ) {
        let tools = self.clone();
        tokio::spawn(async move {
            let schema = lane.input_schema(&tool);
            let asked = Asked {
                step_id: &starting.key,
                tool: &tool,
                tool_call_id: &starting.key,
                call_key: None,
                schema: schema.as_ref(),
            };
            let decided = tools
                .decide(
                    &starting.reference,
                    &hooks,
                    asked,
                    &starting.args,
                    &starting.cancelled,
                )
                .await;
            let reply = match decided {
                Decided::Stopped(reply) => reply,
                Decided::Refuse { reason, text, .. } => {
                    let (outcome, _) =
                        tools.refused_answer(&starting.reference, (reason, &text), loop_ticket);
                    json!({"result": outcome})
                }
                Decided::Send { input, .. } => {
                    tools.send_unkeyed(
                        starting,
                        lane,
                        tool,
                        handle,
                        &record,
                        input,
                        Some(loop_ticket),
                    );
                    return;
                }
            };
            let running_key = starting.running_key();
            let _ = starting.settled.send(Some(reply));
            forget_uncollected_call(tools.running.clone(), running_key, starting.settled);
        });
    }
}

/// What the hooks left of a call that is to be sent.
pub(super) struct CheckedCall {
    pub input: Value,
    pub changes: Vec<Change>,
    pub loop_ticket: Option<Ticket>,
}

/// A call without a durable key that was claimed by its id.
pub(super) struct Unkeyed {
    pub target: NoticeTarget,
    pub reference: String,
    pub session: String,
    /// The model's id for the call, which is all that names it.
    pub key: String,
    pub args: Value,
    pub settled: watch::Sender<Option<Value>>,
    pub answer: watch::Receiver<Option<Value>>,
    pub cancelled: Arc<Mutex<bool>>,
    pub activity: crate::agent_data::freeze::Activity,
}

impl Unkeyed {
    pub(super) fn running_key(&self) -> (String, String) {
        (self.session.clone(), self.key.clone())
    }
}
