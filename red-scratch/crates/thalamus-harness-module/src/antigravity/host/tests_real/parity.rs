//! What an Antigravity chat does as a chat on any other harness does: the shared runner's
//! groups, each driven through the real agent.
use super::super::steers::Gate;
use super::*;
use crate::runner::store::tool_call_records::CallState;
use crate::runner::{Binding, Refusal};
use subc_protocol::Principal;
use tokio::sync::Semaphore;

mod erase;
mod facts;
mod limits;
mod numbers;
mod output_refs;
mod quiet_call;
mod samples;
mod send_limits;
mod wake_and_commands;
mod words;

const PROMPT: &str = "ANTIGRAVITY_READER_SAMPLE: Please echo the sample text.";
const PHONE: &str = "phone-sender";

/// The plan with a phone app that may start turns, steer and interrupt.
fn phone_plan() -> Value {
    let mut plan = plan();
    plan["senders"] = json!([{"module": PHONE, "idle_start": true, "interrupt": true}]);
    plan
}

fn as_module(binding: &Binding, module: &str) -> Binding {
    let mut other = binding.clone();
    other.principal = Some(Principal::Reserved {
        module_id: module.into(),
    });
    other
}

/// Start a run in a chat that has its plan; answers the run.
async fn go_on(module: &Module, binding: &Binding, id: &str, prompt: &str) -> Value {
    module
        .start_run_with(binding, json!({"send_id": id, "prompt": prompt}))
        .await
}

/// Hold the plan's `echo` calls until permits are added.
fn hold_tools(rig: &Rig) -> Arc<Semaphore> {
    let gate = Arc::new(Semaphore::new(0));
    *rig.provider.tool_gate.lock().unwrap() = Some(gate.clone());
    gate
}

fn echo_calls(rig: &Rig) -> usize {
    rig.provider
        .requests
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, request)| request["name"] == "echo")
        .count()
}

/// Wait until `done` answers something, or fail naming `what`.
async fn until<T>(what: &str, mut done: impl AsyncFnMut() -> Option<T>) -> T {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(45);
    loop {
        if let Some(found) = done().await {
            return found;
        }
        assert!(tokio::time::Instant::now() < deadline, "never: {what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn called(rig: &Rig, calls: usize) {
    until("the agent calls echo", async || {
        (echo_calls(rig) >= calls).then_some(())
    })
    .await;
}

/// Dispatch a request that must be refused; answers the refusal.
async fn refused(module: &Module, binding: &Binding, method: &str, params: Value) -> Refusal {
    let request = json!({"method": method, "params": params}).to_string();
    match Box::pin(module.runner.dispatch(binding, request.as_bytes())).await {
        Ok(answer) => panic!("{method} was not refused: {answer}"),
        Err(refusal) => refusal,
    }
}

async fn withdraw(module: &Module, caller: &Binding, sender: &str, id: &str) -> Value {
    module
        .call(
            caller,
            "session.retract",
            json!({"submission_id": json!([sender, id]).to_string()}),
        )
        .await
}

async fn receipt(module: &Module, binding: &Binding, id: &str) -> Value {
    module
        .call(binding, "session.send_status", json!({"send_id": id}))
        .await
}

/// Wait until the send `id` has a run and that run is over; answers the run's status.
async fn run_of(module: &Module, sender: &Binding, owner: &Binding, id: &str) -> Value {
    let run = until(&format!("{id} has a run"), async || {
        let sent = receipt(module, sender, id).await;
        (sent["delivered"]["ref"].is_string()).then(|| sent["run_id"].clone())
    })
    .await;
    settle(&module.runner, owner, &run, 45).await
}

/// Each item of a request's contents by what it is, without the agent's wrapper and without
/// message numbers.
fn items(request: &Value) -> Vec<String> {
    let plain = |text: &str| {
        text.strip_prefix('§')
            .and_then(|rest| rest.split_once("§ "))
            .map_or(text, |(_, words)| words)
            .to_owned()
    };
    request["contents"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| {
            let parts = item["parts"].as_array().unwrap();
            let text = plain(parts[0]["text"].as_str().unwrap_or_default());
            if let Some(words) = text.strip_prefix("<USER_REQUEST>\n") {
                return format!("user: {}", words.split("\n</USER_REQUEST>").next().unwrap());
            }
            if parts.iter().any(|part| part.get("functionCall").is_some()) {
                return "call".into();
            }
            if parts
                .iter()
                .any(|part| part.get("functionResponse").is_some())
            {
                return "results".into();
            }
            format!("{}: {text}", item["role"].as_str().unwrap())
        })
        .collect()
}

/// Messages wait behind a running tool call. The owner and the phone each withdraw one of
/// their own, "Send now" puts another into the running turn, and one that was put there is
/// withdrawn before the agent has it. The model gets the promoted message after the call's
/// result and never sees the others.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_waiting_messages_are_withdrawn_and_promoted() {
    let rig = Rig::new();
    let tools = hold_tools(&rig);
    let module = rig.start().await;
    let owner = rig.binding();
    let phone = as_module(&owner, PHONE);
    let run = module
        .start_run_planned(&owner, "start", PROMPT, phone_plan())
        .await;
    called(&rig, 1).await;
    for (sender, id) in [
        (&owner, "owners"),
        (&phone, "phones"),
        (&phone, "promoted"),
        (&phone, "taken back"),
    ] {
        let sent = module
            .call(
                sender,
                "session.send",
                json!({"send_id": id, "prompt": format!("Words of {id}."), "delivery": ["idle_start"]}),
            )
            .await;
        assert_eq!(sent["state"], "pending", "{id}: {sent}");
    }

    // Another sender's message is not the phone's to withdraw; its own is.
    let refusal = refused(
        &module,
        &phone,
        "session.retract",
        json!({"submission_id": json!(["prefrontal-core", "owners"]).to_string()}),
    )
    .await;
    assert_eq!(refusal.code, "scope_owner_mismatch", "{refusal:?}");
    assert_eq!(
        withdraw(&module, &phone, PHONE, "phones").await,
        "retracted"
    );
    assert_eq!(
        withdraw(&module, &owner, "prefrontal-core", "owners").await,
        "retracted"
    );
    assert_eq!(
        withdraw(&module, &owner, "prefrontal-core", "owners").await,
        "not_pending"
    );

    let promote = |id: &str, request: &str| json!({"send_id": id, "request_id": request});
    for id in ["promoted", "taken back"] {
        let answer = module
            .call(&phone, "session.promote", promote(id, id))
            .await;
        assert_eq!(answer, json!({"outcome": "promoted"}), "{id}: {answer}");
    }
    let session = module
        .host
        .open_session(&owner.session_ref().unwrap())
        .unwrap();
    until("the host keeps both promoted messages", async || {
        let turn = session.turn.lock().unwrap().clone()?;
        (turn.steers.keeps("Words of promoted.") && turn.steers.keeps("Words of taken back."))
            .then_some(())
    })
    .await;
    assert_eq!(
        withdraw(&module, &phone, PHONE, "taken back").await,
        "retracted"
    );
    let withdrawn = module
        .call(&phone, "session.promote", promote("phones", "too late"))
        .await;
    assert_eq!(withdrawn["outcome"], "not_queued", "{withdrawn}");

    tools.add_permits(1);
    let status = settle(&module.runner, &owner, &run, 45).await;
    assert_eq!(status["state"], "completed", "{status}");
    let planners = planners_from(&rig, 0);
    assert_eq!(planners.len(), 2, "{planners:?}");
    assert_eq!(
        items(&planners[1]),
        [
            format!("user: {PROMPT}"),
            "call".into(),
            "results".into(),
            "user: Words of promoted.".into(),
        ]
    );
    let landed = until("the promoted message's receipt", async || {
        let sent = receipt(&module, &phone, "promoted").await;
        sent.get("delivered").is_some().then_some(sent)
    })
    .await;
    assert_eq!(landed["run_id"], run, "{landed}");
    assert_eq!(landed["delivered"]["as"], "step", "{landed}");
    assert_eq!(
        withdraw(&module, &phone, PHONE, "promoted").await,
        "already_started"
    );
    let again = module
        .call(&phone, "session.promote", promote("promoted", "again"))
        .await;
    assert_eq!(again["outcome"], "delivered", "{again}");
    module.stop().await;
}

/// A person takes a message back at the very moment the agent's turn is stopped to let it
/// in. It is too late: were it withdrawn then, the run would stand stopped with nothing to
/// go on with. The run goes on with the message.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_a_message_the_turn_stopped_for_can_no_longer_be_withdrawn() {
    let rig = Rig::new();
    let tools = hold_tools(&rig);
    let module = rig.start().await;
    let owner = rig.binding();
    let gate = Arc::new(Gate::default());
    *module.host.steer_gate.lock().unwrap() = Some(gate.clone());
    let run = module.start_run(&owner, "start", PROMPT).await;
    called(&rig, 1).await;
    module
        .call(
            &owner,
            "session.send",
            json!({"send_id": "late", "prompt": "One more thing.", "delivery": "steer"}),
        )
        .await;
    let session = module
        .host
        .open_session(&owner.session_ref().unwrap())
        .unwrap();
    until("the host keeps the message", async || {
        let turn = session.turn.lock().unwrap().clone()?;
        turn.steers.keeps("One more thing.").then_some(())
    })
    .await;
    tools.add_permits(1);
    tokio::time::timeout(Duration::from_secs(30), gate.reached.notified())
        .await
        .expect("the agent's turn was never stopped for the message");
    assert_eq!(
        withdraw(&module, &owner, "prefrontal-core", "late").await,
        "already_started"
    );
    gate.go.notify_one();
    let status = settle(&module.runner, &owner, &run, 45).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(
        items(planners_from(&rig, 0).last().unwrap()).last(),
        Some(&"user: One more thing.".to_owned())
    );
    module.stop().await;
}

/// The phone interrupts a turn whose tool call runs and in which a steer waits. The turn
/// ends `cancelled` with no reason, the interrupting message starts the next one, and the
/// waiting steer isn't lost. When the agent's process goes away while a tool call runs, the
/// run can't go on and names that as its reason, before and after a module restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_an_interrupt_stops_the_turn_and_a_lost_agent_leaves_a_reason() {
    let rig = Rig::new();
    let _tools = hold_tools(&rig);
    let module = rig.start().await;
    let owner = rig.binding();
    let phone = as_module(&owner, PHONE);
    let running = module
        .start_run_planned(&owner, "running", PROMPT, phone_plan())
        .await;
    called(&rig, 1).await;
    module
        .call(
            &owner,
            "session.send",
            json!({"send_id": "steer", "prompt": "Words of steer.", "delivery": "steer"}),
        )
        .await;
    let sent = module
        .call(
            &phone,
            "session.send",
            json!({"send_id": "interrupt", "prompt": "Words of interrupt.", "delivery": "interrupt"}),
        )
        .await;
    assert_ne!(sent["run_id"], running, "{sent}");
    let stopped = settle(&module.runner, &owner, &running, 45).await;
    assert_eq!(stopped["state"], "cancelled", "{stopped}");
    assert!(stopped.get("reason").is_none(), "{stopped}");
    let interrupting = run_of(&module, &phone, &owner, "interrupt").await;
    assert_eq!(interrupting["state"], "completed", "{interrupting}");
    let steered = run_of(&module, &owner, &owner, "steer").await;
    assert_eq!(steered["state"], "completed", "{steered}");
    let last = items(planners_from(&rig, 0).last().unwrap());
    for words in ["user: Words of interrupt.", "user: Words of steer."] {
        assert_eq!(
            last.iter().filter(|item| *item == words).count(),
            1,
            "{words}: {last:?}"
        );
    }
    let at = |words: &str| last.iter().position(|item| item == words);
    assert!(
        at("user: Words of interrupt.") < at("user: Words of steer."),
        "{last:?}"
    );

    let lost = go_on(&module, &owner, "lost", &format!("{PROMPT} Once more.")).await;
    called(&rig, 2).await;
    let session = module
        .host
        .open_session(&owner.session_ref().unwrap())
        .unwrap();
    let live = session.live.lock().await.clone().unwrap();
    let process = live.process.lock().await.take().unwrap();
    process.stop().await;
    let ended = settle(&module.runner, &owner, &lost, 45).await;
    assert_eq!(ended["state"], "interrupted", "{ended}");
    assert_eq!(ended["reason"], "host_exited", "{ended}");
    drop((live, session));
    module.stop().await;
    let module = rig.start().await;
    module.runner.background_recovery().await;
    for method in ["run.status", "run.result"] {
        let again = module.call(&owner, method, json!({"run_id": lost})).await;
        assert_eq!(again["reason"], "host_exited", "{method}: {again}");
    }
    module.stop().await;
}

/// The agent needs a moment to stop. A message handed over in that moment is taken once the
/// stopped turn is over and its run has ended, not refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_a_message_waits_for_the_turn_it_stops() {
    let rig = Rig::new();
    let _tools = hold_tools(&rig);
    let module = rig.start().await;
    let owner = rig.binding();
    let reference = owner.session_ref().unwrap();
    let run = module.start_run(&owner, "start", PROMPT).await;
    called(&rig, 1).await;
    let record = module.runner.session(&reference).unwrap().unwrap();
    let native = record.host.as_ref().unwrap().id.clone();
    let mut request = rig
        .ledger
        .lock()
        .unwrap()
        .session_receipts(&native)
        .unwrap()[0]
        .request
        .clone();
    request.delivery_id = DeliveryId("llmr:after-the-stop".into());
    request.text = "Words after the stop.".into();
    request.text_sha256 = None;
    module.host.interrupt(&record.key, &native).await.unwrap();
    let receipt = module.host.deliver(&record.key, request).await.unwrap();
    assert_eq!(receipt.state, ReceiptState::HandedToHost);
    let active = module.runner.admitted_run(&reference).unwrap();
    assert!(
        active.is_none_or(|active| run != active.run_id.as_str()),
        "the stopped run hasn't ended"
    );
    module.stop().await;
}

/// "Stop everything" while a plan tool runs: the turn ends, its call is stopped in the
/// module's tool server, and only then is the tool's provider asked to stop what it runs
/// for the chat. The next message runs as usual.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_stop_all_stops_the_turn_its_call_and_the_provider() {
    let rig = Rig::new();
    let _tools = hold_tools(&rig);
    rig.provider
        .stop_session
        .lock()
        .unwrap()
        .insert("prefrontal-core".into());
    let stopped = json!({"kind": "consult", "id": "consult-1", "label": "Asking the reviewer",
        "outcome": "stopped"});
    rig.provider
        .stop_replies
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), json!({"items": [stopped]}));
    let module = rig.start().await;
    let owner = rig.binding();
    let reference = owner.session_ref().unwrap();
    let run = module.start_run(&owner, "start", PROMPT).await;
    called(&rig, 1).await;
    let open = module.runner.open_tool_calls_of(&reference).unwrap();
    assert_eq!(open.len(), 1, "{open:?}");
    let reply = module
        .call(
            &owner,
            "session.stop_all",
            json!({"request_id": "stop-1", "run_id": run}),
        )
        .await;
    assert_eq!(
        reply,
        json!({"providers": [{"provider": "prefrontal-core", "outcome": "answered", "items": [stopped]}],
            "runner": {"items": []}})
    );
    let status = module
        .call(&owner, "run.status", json!({"run_id": run}))
        .await;
    assert_eq!(status["state"], "cancelled", "{status}");
    let record = until("the call's record is settled", async || {
        module
            .runner
            .tool_call_record(&reference, &open[0].call_key)
            .unwrap()
            .filter(|record| record.state == CallState::Done)
    })
    .await;
    assert_eq!(
        record.outcome.as_ref().unwrap()["outcome"],
        "cancelled",
        "{record:?}"
    );
    *rig.provider.tool_gate.lock().unwrap() = None;
    let next = module.start_run(&owner, "next", PROMPT).await;
    let status = settle(&module.runner, &owner, &next, 45).await;
    assert_eq!(status["state"], "completed", "{status}");
    module.stop().await;
}
