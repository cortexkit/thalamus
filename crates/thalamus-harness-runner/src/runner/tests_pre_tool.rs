//! The `pre_tool` hooks of a plan tool call through the lane every host uses: what reaches the
//! tool's provider, what is stored, what a repeated request and another module instance get,
//! and what readers see.
use super::stand_in::{fixture, owner, Fixture};
use super::test_providers::{attach_to_runner, Mc};
use super::tests::worker_plan;
use super::*;
use crate::head_tools::{HeadTools, ToolOp};
use std::sync::Arc;
use std::time::Duration;
use store::tool_call_records::{CallState, ToolCallRecord};
use tokio::sync::oneshot;

pub(super) const KEY: &str = "msg_a/call_1";

/// One subscription to `phase`, of provider `module`, for every tool.
fn item(module: &str, phase: &str, on_unavailable: &str) -> Value {
    json!({"provider": module, "params": {}, "subscriptions": [{"hook": "pre_tool",
        "phase": phase, "ops": [], "on_unavailable": on_unavailable, "budget_ms": 20_000}]})
}

/// Shared with the tests of the `post_tool` hooks.
pub(super) struct Rig {
    pub f: Fixture,
    pub mc: Arc<Mc>,
    pub reference: String,
    pub native: String,
    pub tools: Arc<HeadTools>,
}

/// The module's plan tool calls for the fixture's host, as the module starts them.
fn lane(f: &Fixture) -> Arc<HeadTools> {
    let transport = Arc::new(crate::bridge::shim_v4::Transport::default());
    transport.set_ingest(f.runner.clone());
    HeadTools::new(
        f.runner.clone(),
        transport,
        f.ledger.clone(),
        Some(f.host.clone() as Arc<dyn host::Host>),
    )
}

impl Rig {
    async fn new(items: Vec<Value>) -> Self {
        Self::with(items, |_, _| {}).await
    }

    /// A session with a running turn, whose plan names the hooks `items`.
    pub async fn with(items: Vec<Value>, change: impl FnOnce(&Fixture, &mut Value)) -> Self {
        let f = fixture();
        let mc = Arc::new(Mc::default());
        attach_to_runner(&f.runner, &f.store, &mc);
        f.provider.tool_schemas.lock().unwrap().insert(
            ("aft".into(), "bash".into()),
            json!({"type": "object", "properties": {"command": {"type": "string"}},
                "required": ["command"], "additionalProperties": false}),
        );
        f.provider.tool_replies.lock().unwrap().insert(
            ("aft".into(), "bash".into()),
            json!({"content": [{"type": "text", "text": "RAN"}]}),
        );
        let mut plan = worker_plan();
        change(&f, &mut plan);
        let declared: Vec<_> = items
            .iter()
            .flat_map(|item| item["subscriptions"].as_array().unwrap().clone())
            .collect();
        *mc.declaration.lock().unwrap() = Some(json!({"subscriptions": declared}));
        plan["step_transform_items"] = json!(items);
        f.call(
            &owner(),
            "session.send",
            json!({"prompt": "go", "send_id": "a", "plan": plan}),
        )
        .await
        .unwrap();
        let reference = owner().session_ref().unwrap();
        f.handover_finished(&reference).await;
        f.observe(&reference).await;
        let native = f.runner.session(&reference).unwrap().unwrap();
        let native = native.host.unwrap().native_id.0;
        let tools = lane(&f);
        Self {
            f,
            mc,
            reference,
            native,
            tools,
        }
    }

    /// Script the answer of every hook in `phase`.
    fn answers(&self, phase: &str, answer: Value) {
        let mut answers = self.mc.phase_answers.lock().unwrap();
        answers.insert(phase.into(), answer);
    }

    /// Hold the next hook after its provider got the request: `.0` tells that it did, and `.1`
    /// lets it answer.
    pub fn hold_hook(&self) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (entered, arrived) = oneshot::channel();
        let (release, released) = oneshot::channel();
        *self.mc.hook_gate.lock().unwrap() = Some((entered, released));
        (arrived, release)
    }

    pub async fn ask(&self, op: ToolOp, request: Value) -> Result<Value, &'static str> {
        let target = self.tools.notice_target(&self.reference);
        self.tools
            .call(target, &self.reference, &self.native, op, &request)
            .await
    }

    async fn execute(&self) -> Result<Value, &'static str> {
        self.ask(ToolOp::Execute, written()).await
    }

    /// Ask for the call until it has its answer, as a host does.
    pub async fn settled(&self) -> Value {
        self.settle(written()).await
    }

    pub async fn settle(&self, request: Value) -> Value {
        for _ in 0..100 {
            match self.ask(ToolOp::Execute, request.clone()).await {
                Ok(answer) if answer["pending"] != true => return answer,
                Ok(_) | Err(steps::RECOVERING) => {}
                Err(reason) => panic!("{reason}"),
            }
        }
        panic!("the call never settled");
    }

    /// Another module instance over the same store and host.
    pub fn restart(&mut self) {
        self.f.restart();
        attach_to_runner(&self.f.runner, &self.f.store, &self.mc);
        self.tools = lane(&self.f);
    }

    pub fn record(&self) -> Option<ToolCallRecord> {
        let runner = &self.f.runner;
        runner.tool_call_record(&self.reference, KEY).unwrap()
    }

    /// The arguments of each call that reached `module`'s tool.
    pub fn sent(&self, module: &str) -> Vec<Value> {
        let requests = self.f.provider.requests.lock().unwrap();
        requests
            .iter()
            .filter(|(to, body)| to == module && body["name"] == "bash")
            .map(|(_, body)| body["arguments"].clone())
            .collect()
    }

    pub fn hooks(&self) -> Vec<Value> {
        let calls = self.mc.calls_to("transform.hook");
        calls.into_iter().map(|c| c["params"].clone()).collect()
    }

    /// The host stores the reply that made the call, with the arguments the model wrote and
    /// `state` as what the host kept of its end, and the turn finishes.
    pub async fn store_reply(&self, state: Value) {
        let mut state = state;
        state["input"] = written()["args"].clone();
        self.f.host.push(
            json!({"id": "msg_a", "type": "assistant", "finish": "tool-calls",
            "time": {"created": 5, "completed": 6}, "content": [
                {"type": "tool", "id": "call_1", "name": "bash", "state": state}]}),
        );
        self.f.host.answer(&self.f.host.only(), "done");
        self.f.observe(&self.reference).await;
    }

    pub async fn read(&self, op: &str, params: Value) -> Value {
        self.f.call(&owner(), op, params).await.unwrap()
    }

    pub async fn run_calls(&self) -> Value {
        let run = self.f.runner.store.read(&self.reference, |tx| {
            Ok(tx.runs::<RunRecord>()?.first().unwrap().run_id.clone())
        });
        let page = self.read("run.tool_calls", json!({"run_id": run.unwrap()}));
        page.await["calls"].clone()
    }

    /// The live event of the call's end.
    fn finished(&self) -> Value {
        let events = self.f.runner.store.events_after(&self.reference, None, 200);
        let mut ends = events.unwrap().into_iter().filter_map(|(_, frame)| {
            let event = frame["event"].clone();
            (event["type"] == "tool_finished" && event["call_key"] == KEY).then_some(event)
        });
        let end = ends.next().expect("the call's end was told");
        assert!(ends.next().is_none(), "the call ended twice");
        end
    }

    fn dispatch_row(&self) -> bool {
        let store = &self.f.runner.store;
        let found = store.snapshot(&self.reference, |tx| tx.call_dispatch(KEY));
        found.unwrap().is_some()
    }
}

/// The host's request for the call, with the arguments the model wrote.
pub(super) fn written() -> Value {
    json!({"call_id": "call_1", "call_key": KEY, "tool": "bash",
        "args": {"command": "rm -r build"}})
}

fn rewritten() -> Value {
    json!({"command": "trash build"})
}

fn mutate() -> Value {
    json!({"answer": "mutate", "input": rewritten(), "note": "uses the trash"})
}

/// The request for another call of the same step.
pub(super) fn call(number: u32) -> Value {
    let mut request = written();
    request["call_id"] = json!(format!("call_{number}"));
    request["call_key"] = json!(format!("msg_a/call_{number}"));
    request
}

/// The arguments of every call in `page`, wherever its form keeps them.
fn arguments_in(page: &Value, found: &mut Vec<Value>) {
    match page {
        Value::Object(members) => {
            for (name, member) in members {
                if matches!(name.as_str(), "input" | "arguments" | "args") {
                    let parsed = member
                        .as_str()
                        .and_then(|text| serde_json::from_str(text).ok());
                    found.push(parsed.unwrap_or_else(|| member.clone()));
                }
                arguments_in(member, found);
            }
        }
        Value::Array(items) => items.iter().for_each(|item| arguments_in(item, found)),
        _ => {}
    }
}

#[tokio::test]
async fn a_rewritten_call_runs_with_the_final_arguments_and_reads_as_the_model_wrote_it() {
    let rig = Rig::new(vec![
        item("rules", "mutate", "refuse"),
        item("rules", "validate", "refuse"),
    ])
    .await;
    rig.answers("mutate", mutate());
    rig.answers("validate", json!({"answer": "pass"}));
    let answer = rig.settled().await;
    assert_eq!(answer["result"]["outcome"], "completed", "{answer}");
    assert_eq!(rig.sent("aft"), [rewritten()]);
    let hooks = rig.hooks();
    assert_eq!(hooks.len(), 2, "{hooks:?}");
    assert_eq!(hooks[0]["input"], written()["args"]);
    assert_eq!(hooks[1]["input"], rewritten());
    assert_eq!(hooks[0]["step_id"], "msg_a");

    // The host asks again with what the model wrote, and gets the recorded answer.
    assert_eq!(rig.settled().await, answer);
    assert_eq!((rig.hooks().len(), rig.sent("aft").len()), (2, 1));
    let record = rig.record().unwrap();
    assert_eq!(
        serde_json::to_value(record.pre_tool.unwrap()).unwrap(),
        json!({"args": rewritten(), "changes": [{"module": "rules", "hook": "pre_tool",
            "phase": "mutate", "op": "mutate", "note": "uses the trash"}]})
    );

    rig.store_reply(json!({"status": "completed",
        "content": [{"type": "text", "text": "RAN"}]}))
        .await;
    let calls = rig.run_calls().await;
    assert_eq!(calls[0]["args"], rewritten(), "{calls}");
    assert_eq!(calls[0]["outcome"], "succeeded", "{calls}");
    assert_eq!(calls[0]["dispatched_to"], "aft", "{calls}");
    let reads = [
        ("session.read", json!({"include_display_facts": true})),
        ("session.history", json!({"limit": 50})),
        ("session.history", json!({"limit": 50, "form": "display"})),
    ];
    for (op, params) in reads {
        let page = rig.read(op, params).await;
        let mut shown = Vec::new();
        arguments_in(&page, &mut shown);
        let model_wrote = written()["args"].clone();
        assert!(!shown.is_empty(), "{op}: {page}");
        assert!(
            shown.iter().all(|args| *args == model_wrote),
            "{op}: {shown:?}"
        );
        assert!(
            !page.to_string().contains("trash"),
            "{op} shows the change: {page}"
        );
    }
    assert_eq!(rig.finished()["outcome"], "ok");

    // The change is known for as long as the call is listed: the host's stored result ends
    // the call's record, and the record's time runs out a month later.
    assert_eq!(rig.record().unwrap().state, CallState::Tombstone);
    let store = &rig.f.runner.store;
    store.prune_tool_call_tombstones(u64::MAX / 4).unwrap();
    assert_eq!(rig.run_calls().await, calls);
}

#[tokio::test]
async fn a_denied_call_is_never_sent_and_says_so_everywhere() {
    let mut rig = Rig::new(vec![item("rules", "validate", "refuse")]).await;
    let text = "Don't delete the build folder.";
    rig.answers("validate", json!({"answer": "deny", "text": text}));
    let answer = rig.settled().await;
    let result = json!({"content": [{"type": "text", "text": text}], "isError": true});
    assert_eq!(
        answer["result"],
        json!({"outcome": "completed", "result": result})
    );
    assert!(rig.sent("aft").is_empty());
    assert!(!rig.dispatch_row(), "a dispatch is recorded");
    assert!(
        !rig.f.runner.run_stopping(&rig.reference, &rig.run()),
        "the run goes on"
    );

    // Another module instance answers the same, and doesn't ask.
    rig.answers("validate", json!({"answer": "pass"}));
    rig.restart();
    assert_eq!(rig.settled().await, answer);
    assert_eq!((rig.hooks().len(), rig.sent("aft").len()), (1, 0));

    // The host stores the text like any tool error.
    rig.store_reply(json!({"status": "error", "error": {"message": text}}))
        .await;
    let calls = rig.run_calls().await;
    assert_eq!(calls[0]["outcome"], "refused", "{calls}");
    assert_eq!(calls[0]["reason"], "pre_tool_denied", "{calls}");
    assert_eq!(calls[0]["args"], written()["args"], "{calls}");
    assert!(calls[0].get("dispatched_to").is_none(), "{calls}");
    let end = rig.finished();
    assert_eq!(
        (&end["outcome"], &end["reason"]),
        (&json!("denied"), &json!("pre_tool_denied"))
    );
    let page = rig
        .read("session.read", json!({"include_display_facts": true}))
        .await;
    let times = page["messages"].as_array().unwrap().iter();
    let time = times
        .flat_map(|m| m["tool_times"].as_array())
        .flatten()
        .next();
    let time = time.unwrap_or_else(|| panic!("{page}"));
    assert_eq!(
        (&time["unanswered"], &time["reason"]),
        (&json!("denied"), &json!("pre_tool_denied"))
    );
    assert!(time.get("schema_pin").is_none(), "{time}");
    let shown = rig
        .read("session.history", json!({"limit": 50, "form": "display"}))
        .await;
    assert!(
        shown.to_string().contains(r#""unanswered":"denied""#),
        "{shown}"
    );
}

#[tokio::test]
async fn a_call_whose_check_could_not_be_made_is_not_executed_or_goes_on_as_planned() {
    let rig = Rig::new(vec![item("rules", "validate", "refuse")]).await;
    let answer = rig.settled().await;
    let text = "pre_tool_unavailable: rules; the tool was not executed";
    assert_eq!(
        answer["result"]["result"]["content"][0]["text"], text,
        "{answer}"
    );
    assert_eq!(answer["result"]["result"]["isError"], true);
    assert!(rig.sent("aft").is_empty() && !rig.dispatch_row());
    rig.store_reply(json!({"status": "error", "error": {"message": text}}))
        .await;
    let calls = rig.run_calls().await;
    assert_eq!(calls[0]["outcome"], "not_executed", "{calls}");
    assert_eq!(calls[0]["reason"], "pre_tool_unavailable", "{calls}");
    assert_eq!(rig.finished()["reason"], "pre_tool_unavailable");

    let rig = Rig::new(vec![item("rules", "validate", "pass")]).await;
    let answer = rig.settled().await;
    assert_eq!(answer["result"]["outcome"], "completed", "{answer}");
    assert_eq!(rig.sent("aft"), [written()["args"].clone()]);
    assert!(
        rig.record().unwrap().pre_tool.is_none(),
        "nothing was changed"
    );
}

impl Rig {
    pub fn run(&self) -> String {
        self.f.runner.active_run_id(&self.reference).unwrap()
    }
}

#[tokio::test]
async fn a_rewrite_the_tool_cannot_take_is_not_sent() {
    let rig = Rig::new(vec![item("rules", "mutate", "pass")]).await;
    rig.answers(
        "mutate",
        json!({"answer": "mutate", "input": {"cmd": "ls"}}),
    );
    let answer = rig.settled().await;
    let text = answer["result"]["result"]["content"][0]["text"]
        .as_str()
        .unwrap();
    assert!(text.starts_with("invalid_arguments: rules"), "{text}");
    assert!(rig.sent("aft").is_empty() && !rig.dispatch_row());
    assert_eq!(rig.record().unwrap().refused(), Some("invalid_arguments"));
}

/// After the record says that the call goes out, no module instance asks a hook again. A lost
/// read-only call is sent once more as it was sent before, with the final arguments.
#[tokio::test]
async fn a_restart_after_the_call_went_out_asks_no_hook_again() {
    for in_catalog in [false, true] {
        restarted_after_the_call_went_out(in_catalog).await;
    }
}

/// When the plan's catalog calls a tool read-only, the manifest can't overrule it: that can be
/// newer than the plan.
async fn restarted_after_the_call_went_out(in_catalog: bool) {
    use subc_protocol::manifest::ExecutionMode;
    crate::head_tools::set_thread_wait_slice_for_test(Duration::from_millis(300));
    let mut rig = Rig::with(vec![item("rules", "mutate", "refuse")], |f, _| {
        let manifest = if in_catalog {
            let mut modes = f.provider.catalog_modes.lock().unwrap();
            modes.insert(("aft".into(), "bash".into()), "pure".into());
            ExecutionMode::Mutating
        } else {
            ExecutionMode::Pure
        };
        *f.provider.execution_modes.lock().unwrap() = vec![("aft".into(), "bash".into(), manifest)];
    })
    .await;
    rig.answers("mutate", mutate());
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *rig.f.provider.tool_gate.lock().unwrap() = Some(gate);
    assert_eq!(rig.execute().await.unwrap(), json!({"pending": true}));
    let record = rig.record().unwrap();
    assert_eq!(record.state, CallState::Dispatched);
    // An older build sends a lost read-only call from this member.
    assert_eq!(record.args, Some(rewritten()));

    *rig.f.provider.tool_gate.lock().unwrap() = None;
    rig.answers(
        "mutate",
        json!({"answer": "mutate", "input": {"command": "other"}}),
    );
    rig.restart();
    let answer = rig.settled().await;
    assert_eq!(answer["result"]["outcome"], "completed", "{answer}");
    assert_eq!(rig.hooks().len(), 1, "a hook was asked again");
    assert_eq!(rig.sent("aft"), [rewritten(), rewritten()]);
}

/// Before that record, nothing of the call is stored: the next instance starts its hooks again.
/// The host is told to ask with the arguments, not only to wait, so it can.
#[tokio::test]
async fn slow_hooks_answer_the_host_in_time_and_start_again_after_a_restart() {
    crate::head_tools::set_thread_wait_slice_for_test(Duration::from_millis(200));
    let mut rig = Rig::new(vec![item("rules", "mutate", "refuse")]).await;
    rig.answers("mutate", mutate());
    let (arrived, release) = rig.hold_hook();
    let asked = tokio::time::Instant::now();
    assert_eq!(rig.execute().await, Err(steps::RECOVERING));
    assert!(
        asked.elapsed() < Duration::from_secs(5),
        "the request was held open"
    );
    arrived.await.unwrap();
    // The same request joins the hooks that are out.
    assert_eq!(rig.execute().await, Err(steps::RECOVERING));
    assert_eq!(rig.hooks().len(), 1);
    assert!(
        rig.record().is_none(),
        "nothing is stored before the hooks are done"
    );
    let spent = rig.tools.check_time(&rig.reference, KEY);
    assert!(spent >= Duration::from_millis(300), "{spent:?}");

    rig.restart();
    let answer = rig.settled().await;
    assert_eq!(answer["result"]["outcome"], "completed", "{answer}");
    assert_eq!(rig.hooks().len(), 2);
    assert_eq!(rig.sent("aft"), [rewritten()]);
    drop(release);
}

#[tokio::test]
async fn a_call_whose_turn_is_stopped_during_its_hooks_is_not_sent() {
    for by_host in [false, true] {
        let rig = Rig::new(vec![item("rules", "mutate", "refuse")]).await;
        rig.answers("mutate", mutate());
        let (arrived, release) = rig.hold_hook();
        let call = rig.settled();
        let stop = async {
            arrived.await.unwrap();
            if by_host {
                let cancelled = rig.ask(ToolOp::Cancel, written()).await;
                assert_eq!(cancelled, Ok(json!({"accepted": true})));
            } else {
                let run = rig.run();
                rig.read("run.cancel", json!({"run_id": run})).await;
            }
        };
        let (answer, ()) = tokio::join!(call, stop);
        assert_eq!(answer["result"]["code"], "call_not_run", "{answer}");
        let _ = release.send(());
        // The same request again doesn't start the call.
        assert_eq!(rig.settled().await, answer);
        assert!(rig.sent("aft").is_empty() && rig.record().is_none());
        assert_eq!(rig.hooks().len(), 1);
    }
}

/// Once a run was asked to stop, a call of it that comes only then is never sent, though its
/// plan names no hooks and its host still ends the turn. The next run's calls go out again.
#[tokio::test]
async fn a_call_that_comes_after_its_run_was_stopped_is_not_sent() {
    let rig = Rig::new(vec![]).await;
    let (entered, stopping) = oneshot::channel();
    let (end_turn, ended) = oneshot::channel();
    *rig.f.host.pause_next_interrupt.lock().unwrap() = Some((entered, ended));
    let run = rig.run();
    let stop = tokio::spawn({
        let runner = rig.f.runner.clone();
        let request = json!({"method": "run.cancel", "params": {"run_id": run}}).to_string();
        async move { runner.dispatch(&owner(), request.as_bytes()).await }
    });
    stopping.await.unwrap();
    assert_eq!(rig.run(), run, "the host has not ended the turn yet");
    let mut unkeyed = call(2);
    unkeyed.as_object_mut().unwrap().remove("call_key");
    for request in [written(), unkeyed] {
        // The host may cancel a call before the call's own request arrives. The runner doesn't
        // know the call then, and still refuses the request that follows.
        let unknown = rig.ask(ToolOp::Cancel, request.clone()).await.unwrap();
        for _ in 0..2 {
            let answer = rig.settle(request.clone()).await;
            assert_eq!(
                answer["result"]["code"], "call_not_run",
                "{answer} {unknown}"
            );
        }
    }
    assert!(rig.sent("aft").is_empty() && rig.record().is_none());

    end_turn.send(()).unwrap();
    stop.await.unwrap().unwrap();
    rig.read("session.send", json!({"prompt": "again", "send_id": "b"}))
        .await;
    rig.f.handover_finished(&rig.reference).await;
    rig.f.observe(&rig.reference).await;
    assert_ne!(rig.run(), run);
    let answer = rig.settle(call(3)).await;
    assert_eq!(answer["result"]["outcome"], "completed", "{answer}");
    assert_eq!(rig.sent("aft").len(), 1);
}

/// A new call belongs to the newest active run. The host can also ask for a call before its run
/// is seen as active, and a stop that came by then counts for that call.
#[tokio::test]
async fn the_run_a_new_call_belongs_to_says_whether_it_was_stopped() {
    let rig = Rig::new(vec![]).await;
    let store = &rig.f.runner.store;
    let first = rig.run();
    let run = |id: &str, state: &str, stopped: bool| {
        store
            .write(&rig.reference, |tx| {
                let mut run = tx.run_state::<super::RunRecord>(&first)?.unwrap();
                run.run_id = id.into();
                run.state = state.into();
                run.cancel_requested = stopped;
                tx.put_run(id, &run)
            })
            .unwrap();
    };
    for (older, newer, stopping) in [
        (("active", false), None, false),
        (("active", true), None, true),
        (("pending", false), None, false),
        (("pending", true), None, true),
        (("completed", true), None, false),
        (("active", true), Some(("active", false)), false),
        (("active", false), Some(("pending", true)), false),
    ] {
        run(&first, older.0, older.1);
        let newer = newer.unwrap_or(("completed", false));
        run("newer", newer.0, newer.1);
        assert_eq!(
            rig.f.runner.current_run_stopping(&rig.reference),
            stopping,
            "{older:?} {newer:?}"
        );
    }
}

/// Which computer runs the call is read from the final arguments.
#[tokio::test]
async fn a_hook_may_choose_the_computer_or_take_the_choice_back() {
    use super::tests::fakes::ROUTED_TEST_PROVIDER as REMOTE;
    let command = json!({"command": "uname"});
    let there = json!({"command": "uname", "machine": "workstation"});
    for (wrote, left, module) in [(&command, &there, REMOTE), (&there, &command, "aft")] {
        let rig = Rig::with(vec![item("rules", "mutate", "refuse")], |f, plan| {
            f.provider
                .routed_tool(plan, "aft", "bash", &["shell.exec/v1"]);
        })
        .await;
        rig.answers("mutate", json!({"answer": "mutate", "input": left}));
        let mut request = written();
        request["args"] = wrote.clone();
        let answer = rig.settle(request).await;
        assert_eq!(answer["result"]["outcome"], "completed", "{answer}");
        assert_eq!(rig.sent(module), std::slice::from_ref(&command), "{module}");
        assert_eq!(rig.hooks()[0]["input"], *wrote);
        // What ran is listed without the argument that chose the computer.
        assert_eq!(
            rig.record().unwrap().pre_tool.unwrap().args,
            Some(command.clone())
        );
    }
}

/// A call that is refused before it goes out asks nobody. The provider of a tool is asked
/// about its own tool like any other's.
#[tokio::test]
async fn only_calls_that_would_go_out_ask_a_hook() {
    let rig = Rig::new(vec![item("aft", "validate", "refuse")]).await;
    rig.answers("validate", json!({"answer": "pass"}));
    let mut unknown = written();
    unknown["tool"] = json!("not-in-the-plan");
    let answer = rig.settle(unknown).await;
    assert_eq!(answer["result"]["code"], "tool_not_selected", "{answer}");
    let mut broken = written();
    broken["args"] = json!("ls");
    let refused = rig.ask(ToolOp::Execute, broken).await;
    assert_eq!(refused, Err("invalid_request"));
    assert!(rig.hooks().is_empty());
    let answer = rig.settled().await;
    assert_eq!(answer["result"]["outcome"], "completed", "{answer}");
    assert_eq!(rig.hooks().len(), 1);
    // A host without a durable key for its call gets the same checks.
    rig.answers("validate", json!({"answer": "deny", "text": "no"}));
    let mut unkeyed = written();
    unkeyed.as_object_mut().unwrap().remove("call_key");
    let answer = rig.settle(unkeyed).await;
    assert_eq!(answer["result"]["result"]["isError"], true, "{answer}");
    assert_eq!((rig.hooks().len(), rig.sent("aft").len()), (2, 1));
}

/// While a provider thinks, the session can be read and written: neither its lock nor a store
/// transaction is held.
#[tokio::test]
async fn a_hook_holds_no_session_lock_and_no_store_transaction() {
    let rig = Rig::new(vec![item("rules", "validate", "refuse")]).await;
    rig.answers("validate", json!({"answer": "pass"}));
    let (arrived, release) = rig.hold_hook();
    let meanwhile = async {
        arrived.await.unwrap();
        let work = async {
            drop(rig.f.runner.lock(&rig.reference).await);
            rig.read("session.read", json!({})).await;
            let write = |tx: &mut store::Tx<'_>| tx.put_transport(&tx.transport()?.1);
            rig.f.runner.store.write(&rig.reference, write).unwrap();
        };
        tokio::time::timeout(Duration::from_secs(10), work)
            .await
            .expect("the session is free while the hook is out");
        assert!(rig.sent("aft").is_empty());
        release.send(()).unwrap();
    };
    let (answer, ()) = tokio::join!(rig.settled(), meanwhile);
    assert_eq!(answer["result"]["outcome"], "completed");
}

thread_local! { static STATEMENTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

/// The reads of the store and the statements of its writer during one call.
async fn cost(rig: &Rig) -> (usize, usize) {
    use rusqlite::trace::{TraceEvent, TraceEventCodes};
    fn count(event: TraceEvent<'_>) {
        if let TraceEvent::Stmt(..) = event {
            STATEMENTS.set(STATEMENTS.get() + 1);
        }
    }
    let trace = |on: bool| {
        let count = on.then_some(count as fn(TraceEvent<'_>));
        let set = |conn: &mut rusqlite::Connection| {
            conn.trace_v2(TraceEventCodes::SQLITE_TRACE_STMT, count)
        };
        rig.f.store.with_conn_mut(set).unwrap();
    };
    // The first call also opens the lane, which costs what it costs.
    let mut first = written();
    first["call_key"] = json!("msg_0/call_1");
    rig.settle(first).await;
    trace(true);
    STATEMENTS.set(0);
    let profile = tests_sweep_cost::Profile::default();
    tests_sweep_cost::PROFILE.with_borrow_mut(|slot| *slot = Some(profile));
    let answer = rig.settled().await;
    let profile = tests_sweep_cost::PROFILE.with_borrow_mut(Option::take);
    trace(false);
    assert_eq!(answer["result"]["outcome"], "completed", "{answer}");
    (profile.unwrap().read_calls(), STATEMENTS.get())
}

/// What one call of a plan without `pre_tool` costs the store: the call's own statements, and one
/// for each of the four write fences that its rows pass. Hooks that the plan lacks add none.
/// One of the reads is whether the call's run was stopped. One of the statements forgets which
/// scope epoch an earlier dispatch of the call belonged to.
const COST_WITHOUT_HOOKS: (usize, usize) = (11, 34 + 4);

#[tokio::test]
async fn a_plan_without_these_hooks_costs_no_request_and_no_store_access_more() {
    let pre_user = json!({"provider": "rules", "params": {}, "subscriptions": [
        {"hook": "pre_user", "ops": ["append"], "on_unavailable": "pass", "budget_ms": 100}]});
    let mut other_tool = item("rules", "validate", "refuse");
    other_tool["subscriptions"][0]["tools"] = json!(["edit"]);
    for items in [vec![], vec![pre_user], vec![other_tool]] {
        let rig = Rig::new(items.clone()).await;
        let before = rig.hooks().len();
        assert_eq!(cost(&rig).await, COST_WITHOUT_HOOKS, "{items:?}");
        assert_eq!(rig.hooks().len(), before, "{items:?}");
        let rows: i64 = rig
            .f
            .store
            .with_read(|conn| {
                conn.query_row("SELECT count(*) FROM harness_runner_pre_tool", [], |r| {
                    r.get(0)
                })
            })
            .unwrap();
        assert_eq!(rows, 0);
    }
}

/// A build without the table opens the store and reads the record of a rewritten call: it sees
/// a call of the model's own arguments that is out with others, and a refused call that ended
/// with an error.
#[test]
fn a_build_before_the_table_opens_the_store_and_reads_these_calls() {
    use crate::StoreAssembly;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.db");
    let descriptor = serde_json::from_value(crate::tests::ack(&path).storage.unwrap()).unwrap();
    let (db, ledger) = crate::tests::open(&path);
    let opened = store::Store::open(db).unwrap();
    opened
        .write("s", |tx| {
            for (key, pre_tool) in [
                ("m/rewritten", json!({"args": {"a": 2}, "changes": []})),
                ("m/refused", json!({"refused": "pre_tool_denied"})),
            ] {
                let mut record = tests_result_cut::record(key, "c");
                record.args = Some(json!({"a": 2}));
                record.pre_tool = Some(serde_json::from_value(pre_tool).unwrap());
                assert!(tx.record_tool_call(&record, 1)?);
            }
            Ok(())
        })
        .unwrap();
    drop((opened, ledger));

    let old = crate::removals::open(&descriptor).unwrap();
    for (namespace, chain) in crate::store_schema::CHAINS {
        if namespace != "thalamus_pre_tool" {
            thalamus_high_water::restore_install::apply(&old, namespace, chain).unwrap();
        }
    }
    let rows: Vec<(String, String)> = old
        .with_read(|conn| {
            conn.prepare("SELECT call_key,args FROM harness_runner_tool_call ORDER BY call_key")?
                .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
                .collect()
        })
        .unwrap();
    let final_args = r#"{"a":2}"#.to_owned();
    assert_eq!(
        rows,
        [
            ("m/refused".into(), final_args.clone()),
            ("m/rewritten".into(), final_args)
        ]
    );
    // What it writes meanwhile, it writes without a row of its own here.
    old.with_conn_fenced(|tx| {
        tx.execute(
            "UPDATE harness_runner_tool_call SET state='tombstone', args=NULL WHERE call_key='m/rewritten'",
            [],
        )?;
        Ok(())
    })
    .unwrap();
    drop(old);
    let (db, _ledger) = crate::tests::open(&path);
    let opened = store::Store::open(db).unwrap();
    let record = opened.read("s", |tx| tx.tool_call_record("m/rewritten"));
    let record = record.unwrap().unwrap();
    assert_eq!(record.pre_tool.unwrap().args, Some(json!({"a": 2})));
}

/// Adding hooks to a plan changes how long a host may wait for a tool and nothing that says
/// which tools the session has.
#[tokio::test]
async fn a_longer_reply_limit_is_no_change_of_the_tools() {
    let rig = Rig::new(vec![]).await;
    let mut session = rig.f.runner.session(&rig.reference).unwrap().unwrap();
    let bash = json!({"name": "bash", "schema_digest": "d", "schema_epoch": 1,
        "input_schema": {"type": "object"}, "reply": {"max_ms": 5_000}});
    session
        .frozen
        .make_mut()
        .insert(HOST_TOOLS.into(), json!([bash]));
    let plain = session_change::surface(&session);
    let digest = |session: &SessionRecord| signed_floor::offered_tools(session).digest();
    let tools = digest(&session);
    let hook = serde_json::from_value(item("rules", "validate", "refuse")).unwrap();
    session.step_items.push(hook);
    let mut hooked = session_change::surface(&session);
    assert_eq!(hooked["tools"], plain["tools"]);
    assert_eq!(digest(&session), tools);
    pre_tool::serve_waits(&mut hooked);
    let limit = |surface: &Value| surface["tools"][0]["reply"]["max_ms"].as_u64();
    assert_eq!((limit(&plain), limit(&hooked)), (Some(5_000), Some(25_000)));
    // Without hooks the served answer is the same bytes.
    let mut served = plain.clone();
    pre_tool::serve_waits(&mut served);
    assert_eq!(served.to_string(), plain.to_string());
}
