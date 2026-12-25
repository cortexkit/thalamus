//! Which plan's hooks count (llm-runner §10.2, "Hooks at acceptance"): those of the latest
//! accepted plan for a new message and a new run, also while the rest of that plan waits, and
//! for a run that is going on those that it started with and that weren't taken away since.
use super::tests_pre_tool::{call, Rig};
use super::*;
use std::sync::atomic::Ordering;

/// `module` reads messages, checks calls of `bash` and may add to their results.
fn all_hooks(module: &str, budget_ms: u64) -> Value {
    json!({"provider": module, "params": {}, "subscriptions": [
        {"hook": "pre_user", "ops": [], "on_unavailable": "pass", "budget_ms": budget_ms},
        {"hook": "pre_tool", "phase": "validate", "ops": [], "tools": ["bash"],
            "on_unavailable": "refuse", "budget_ms": budget_ms},
        {"hook": "post_tool", "ops": ["append"], "tools": ["bash"],
            "on_unavailable": "pass", "budget_ms": budget_ms}]})
}

fn passing(rig: &Rig) {
    *rig.mc.hook_answer.lock().unwrap() = Some(json!({"answer": "pass"}));
    *rig.mc.result_hook.lock().unwrap() =
        Some(std::sync::Arc::new(|_| Some(json!({"answer": "pass"}))));
}

/// A session whose first run is going on.
async fn rig(items: Vec<Value>) -> Rig {
    let rig = Rig::with(items, |f, _| {
        f.host.in_place.store(true, Ordering::SeqCst);
    });
    let rig = rig.await;
    passing(&rig);
    rig
}

/// Accept a plan whose new system text waits for a rebuild of the history, with `items` as
/// its hooks and `grants` as the user's permissions.
async fn accept(rig: &Rig, generation: u64, items: &[Value], grants: Value) {
    let text = format!("System text {generation}");
    let texts = &rig.f.provider.texts;
    let core = "prefrontal-core".to_owned();
    texts.lock().unwrap().insert(core, text);
    let declared: Vec<Value> = items
        .iter()
        .flat_map(|item| item["subscriptions"].as_array().unwrap().clone())
        .collect();
    *rig.mc.declaration.lock().unwrap() = Some(json!({"subscriptions": declared}));
    let mut plan = super::tests::worker_plan();
    plan["step_transform_items"] = json!(items);
    plan["user_grants"] = grants;
    let refresh = json!({"plan": plan, "policy": "on_history_rebuild", "generation": generation});
    rig.read("session.refresh", refresh).await;
    let session = rig.f.runner.session(&rig.reference).unwrap().unwrap();
    assert_eq!(session.baseline.applied_generation, 0, "the plan applied");
    assert!(session.change.pending.is_some());
}

impl Rig {
    /// The hooks asked since this was called last, as `provider:hook`.
    fn asked(&self) -> Vec<String> {
        let calls = std::mem::take(&mut *self.mc.calls.lock().unwrap());
        let hooks = calls.iter().filter(|c| c["method"] == "transform.hook");
        hooks
            .map(|c| {
                let hook = c["params"]["hook"].as_str().unwrap();
                format!("{}:{hook}", c["provider"].as_str().unwrap())
            })
            .collect()
    }

    async fn runs(&self, number: u32) -> Value {
        let answer = self.settle(call(number)).await;
        assert_eq!(answer["result"]["outcome"], "completed", "{answer}");
        answer
    }

    /// End the run that is going on and start the next with a new message.
    async fn next_run(&self, send_id: &str) {
        self.f.host.answer(&self.f.host.only(), "done");
        self.f.observe(&self.reference).await;
        self.read(
            "session.send",
            json!({"prompt": "again", "send_id": send_id}),
        )
        .await;
        self.f.handover_finished(&self.reference).await;
        self.f.observe(&self.reference).await;
        assert!(self.f.runner.active_run_id(&self.reference).is_some());
    }

    fn kept(&self) -> Vec<u64> {
        let session = self.f.runner.session(&self.reference).unwrap().unwrap();
        let kept = session.change.run_hooks.iter();
        kept.map(|kept| kept.generation).collect()
    }
}

const CALL: [&str; 2] = ["rules:pre_tool", "rules:post_tool"];

#[tokio::test]
async fn what_a_plan_takes_away_counts_at_the_next_hook_call_of_a_run_and_after_a_restart() {
    let mut rig = rig(vec![all_hooks("rules", 1_000)]).await;
    rig.runs(1).await;
    rig.asked();
    rig.runs(2).await;
    assert_eq!(rig.asked(), CALL);

    accept(&rig, 1, &[], json!([])).await;
    assert_eq!(rig.kept(), [0], "the run's own hooks are kept with it");
    rig.runs(3).await;
    assert_eq!(rig.asked(), [""; 0]);
    rig.restart();
    rig.runs(4).await;
    assert_eq!(rig.asked(), [""; 0], "asked again after a restart");

    // Given back while the run still goes on, it is asked again.
    accept(&rig, 2, &[all_hooks("rules", 1_000)], json!([])).await;
    rig.runs(5).await;
    assert_eq!(rig.asked(), CALL);
}

/// A send reads the chat's record and can then wait for its host. A module that is taken away
/// in between isn't asked about the message.
#[tokio::test]
async fn a_waiting_message_is_not_shown_to_a_module_that_was_taken_away_meanwhile() {
    let rig = rig(vec![all_hooks("rules", 1_000)]).await;
    let runner = &rig.f.runner;
    let read_before = runner.session(&rig.reference).unwrap().unwrap();
    rig.asked();
    let ask = || runner.pre_user_prompt(&read_before, "hello".into(), None);
    ask().await.unwrap();
    assert_eq!(rig.asked(), ["rules:pre_user"]);

    accept(&rig, 1, &[], json!([])).await;
    ask().await.unwrap();
    assert_eq!(rig.asked(), [""; 0]);
}

/// A call can be out when the permission is taken away: its result isn't shown any more.
#[tokio::test]
async fn a_result_that_comes_after_its_hook_was_taken_away_is_not_shown_to_it() {
    let rig = rig(vec![all_hooks("rules", 1_000)]).await;
    rig.asked();
    let gate = std::sync::Arc::new(tokio::sync::Semaphore::new(0));
    *rig.f.provider.tool_gate.lock().unwrap() = Some(gate.clone());
    let take_away = async {
        while rig.sent("aft").is_empty() {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert_eq!(rig.asked(), ["rules:pre_tool"]);
        accept(&rig, 1, &[], json!([])).await;
        gate.add_permits(10);
    };
    tokio::join!(rig.runs(1), take_away);
    assert_eq!(rig.asked(), [""; 0]);
}

#[tokio::test]
async fn a_hook_that_a_plan_adds_waits_for_the_next_run_and_not_for_the_rest_of_the_plan() {
    let rig = rig(vec![]).await;
    let applied = rig.f.runner.session(&rig.reference).unwrap().unwrap();
    accept(&rig, 1, &[all_hooks("rules", 1_000)], json!([])).await;
    rig.runs(1).await;
    assert_eq!(
        rig.asked(),
        [""; 0],
        "asked in a run that started without it"
    );
    assert_eq!(rig.kept(), [0]);

    rig.next_run("second").await;
    assert_eq!(rig.asked(), ["rules:pre_user"]);
    rig.runs(2).await;
    let calls = rig.mc.calls_to("transform.hook");
    assert_eq!(calls.len(), 2, "{calls:?}");
    // The hook is new, but the model still sees the tools and the text of the plan in effect.
    for call in &calls {
        assert_eq!(call["params"]["plan_id"], json!(applied.plan_identity));
    }
    // A later plan keeps only what a live run needs.
    accept(&rig, 2, &[], json!([])).await;
    assert_eq!(rig.kept(), [1]);
}

/// A provider that both plans have may do only what both allow.
#[tokio::test]
async fn an_operation_or_a_grant_that_was_taken_away_is_not_used_any_more() {
    let replaces = |ops: Value| {
        let mut item = all_hooks("rules", 1_000);
        item["subscriptions"][2]["ops"] = ops;
        item
    };
    let grant = json!([{"module": "rules", "hook": "post_tool", "tools": ["bash"]}]);
    for (ops, grants) in [
        (json!(["append"]), grant.clone()),
        (json!(["replace"]), json!([])),
        (
            json!(["replace"]),
            json!([{"module": "rules", "hook": "post_tool", "tools": ["edit"]}]),
        ),
    ] {
        let granted = grant.clone();
        let rig = Rig::with(vec![replaces(json!(["replace"]))], |f, plan| {
            f.host.in_place.store(true, Ordering::SeqCst);
            plan["user_grants"] = granted;
        })
        .await;
        passing(&rig);
        *rig.mc.result_hook.lock().unwrap() = Some(std::sync::Arc::new(|_| {
            Some(json!({"answer": "ops", "ops": [{"op": "replace", "block": 0, "value": "X"}]}))
        }));
        let text = |answer: Value| answer["result"]["result"]["content"][0]["text"].clone();
        assert_eq!(text(rig.runs(1).await), "X");
        accept(&rig, 1, &[replaces(ops.clone())], grants.clone()).await;
        rig.asked();
        assert_eq!(text(rig.runs(2).await), "RAN", "{ops} {grants}");
        assert_eq!(rig.asked(), CALL, "it is still asked");
    }
}

/// The time that a host waits for a tool counts the hooks that will be asked, whichever plan
/// the tools come from. The tools themselves stay byte for byte.
#[tokio::test]
async fn a_host_waits_for_the_hooks_in_force() {
    let rig = rig(vec![all_hooks("rules", 1_000)]).await;
    let define = |session: &mut SessionRecord| {
        let bash = json!({"name": "bash", "schema_digest": "d", "schema_epoch": 1,
            "input_schema": {"type": "object"}, "reply": {"max_ms": 5_000}});
        let frozen = session.frozen.make_mut();
        frozen.insert(HOST_TOOLS.into(), json!([bash]));
    };
    let mut session = rig.f.runner.session(&rig.reference).unwrap().unwrap();
    define(&mut session);
    let store = &rig.f.runner.store;
    let put = |tx: &mut store::Tx<'_>| tx.put_session(&session, 1);
    store.write(&rig.reference, put).unwrap();
    let limit = |surface: &Value| {
        let mut served = surface.clone();
        pre_tool::serve_waits(&mut served);
        served["tools"][0]["reply"]["max_ms"].as_u64().unwrap()
    };
    let before = rig.f.runner.surface_on_record(&rig.reference).unwrap();
    assert_eq!(limit(&before), 7_000);

    // A slow hook joins. The next run asks it, so its host has to wait for it.
    let slow = [all_hooks("rules", 1_000), all_hooks("slow", 20_000)];
    accept(&rig, 1, &slow, json!([])).await;
    let after = rig.f.runner.surface_on_record(&rig.reference).unwrap();
    assert_eq!(limit(&after), 47_000);
    assert_eq!(after["tools"].to_string(), before["tools"].to_string());

    // A slow hook that is taken away isn't waited for.
    accept(&rig, 2, &[], json!([])).await;
    let after = rig.f.runner.surface_on_record(&rig.reference).unwrap();
    assert_eq!(limit(&after), 5_000);
}

/// Nothing is kept for a plan that was accepted while no run was going on.
#[tokio::test]
async fn a_plan_accepted_between_runs_keeps_no_earlier_hooks() {
    let rig = rig(vec![all_hooks("rules", 1_000)]).await;
    rig.f.host.answer(&rig.f.host.only(), "done");
    rig.f.observe(&rig.reference).await;
    accept(&rig, 1, &[], json!([])).await;
    assert_eq!(rig.kept(), [0u64; 0]);
}
