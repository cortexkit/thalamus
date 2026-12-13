use super::*;
use crate::runner::test_providers::{attach_to_runner, Mc};

fn subscribing(f: &Fixture, on_unavailable: &str) -> (Arc<Mc>, Value) {
    let mc = Arc::new(Mc::default());
    let subscription = json!({"hook": "pre_user", "ops": ["prepend"],
        "on_unavailable": on_unavailable, "budget_ms": 1500});
    *mc.declaration.lock().unwrap() = Some(json!({"subscriptions": [subscription.clone()]}));
    *mc.hook_answer.lock().unwrap() = Some(json!({"answer": "ops", "ops": [
        {"op": "prepend", "block": 0, "text": "HOOKED: "}
    ]}));
    attach_to_runner(&f.runner, &f.store, &mc);
    let mut plan = worker_plan();
    plan["step_transform_items"] = json!([{"provider": "magic-context", "params": {},
        "subscriptions": [subscription]}]);
    (mc, plan)
}

fn stored_prompts(f: &Fixture) -> Vec<Value> {
    f.runner
        .store
        .read(&owner().session_ref().unwrap(), |tx| {
            Ok(tx
                .sends::<Value>()?
                .into_iter()
                .map(|send| send["prompt"].clone())
                .collect())
        })
        .unwrap()
}

#[tokio::test]
async fn first_send_runs_pre_user_once_and_stores_the_transformed_prompt() {
    let f = fixture();
    let (mc, plan) = subscribing(&f, "refuse");
    let reply = f
        .call(
            &owner(),
            "session.send",
            json!({"prompt": "hello", "send_id": "first", "plan": plan}),
        )
        .await
        .unwrap();
    assert_eq!(reply["state"], "pending", "{reply}");
    assert_eq!(stored_prompts(&f), [json!("HOOKED: hello")]);
    let hooks = mc.calls_to("transform.hook");
    assert_eq!(hooks.len(), 1);
    assert_eq!(hooks[0]["harness"], owner().identity.harness);
    assert_eq!(hooks[0]["session"], "s1");
    assert_eq!(hooks[0]["params"]["blocks"], json!(["hello"]));
    assert_eq!(hooks[0]["params"]["delivery"], "queue");
    assert_eq!(hooks[0]["params"]["at_ms"], 1_000_000);
    f.handover_finished(&owner().session_ref().unwrap()).await;

    f.call(
        &owner(),
        "session.send",
        json!({"prompt": "again", "send_id": "second"}),
    )
    .await
    .unwrap();
    let hooks = mc.calls_to("transform.hook");
    assert_eq!(hooks.len(), 2);
    assert_eq!(hooks[0]["harness"], hooks[1]["harness"]);
    assert_eq!(hooks[0]["session"], hooks[1]["session"]);
}

#[tokio::test(start_paused = true)]
async fn pre_user_cut_off_by_an_upgrade_waits_and_transforms_before_delivery() {
    let f = fixture();
    let (mc, plan) = subscribing(&f, "pass");
    let (entered, wait_for_hook) = tokio::sync::oneshot::channel();
    let (cut, lose_reply) = tokio::sync::oneshot::channel();
    *mc.hook_cut.lock().unwrap() = Some((entered, lose_reply));
    let binding = owner();
    let (sent, ()) = tokio::join!(
        f.call(
            &binding,
            "session.send",
            json!({"prompt":"hold me", "send_id":"upgrade-hook", "plan":plan})
        ),
        async {
            wait_for_hook.await.unwrap();
            f.runner.daemon_upgrade.raise();
            cut.send(()).unwrap();
            // The original 1.5 s call budget expires during the gap, not on the retry.
            tokio::time::advance(std::time::Duration::from_secs(2)).await;
            assert_eq!(mc.calls_to("transform.hook").len(), 1);
            assert!(
                stored_prompts(&f).is_empty(),
                "the prompt was handed over during the gap"
            );
            f.runner.daemon_upgrade.clear();
        },
    );
    assert_eq!(sent.unwrap()["state"], "pending");
    let hooks = mc.calls_to("transform.hook");
    assert_eq!(hooks.len(), 2);
    assert_eq!(hooks[0], hooks[1]);
    assert_eq!(stored_prompts(&f), [json!("HOOKED: hold me")]);
}

#[tokio::test]
async fn first_send_pre_user_refusal_writes_nothing() {
    let f = fixture();
    let (mc, plan) = subscribing(&f, "refuse");
    *mc.hook_answer.lock().unwrap() = None;
    let refusal = f
        .call(
            &owner(),
            "session.send",
            json!({"prompt": "hello", "send_id": "first", "plan": plan}),
        )
        .await
        .unwrap_err();
    assert_eq!(refusal.code, "pre_user_unavailable");
    assert_eq!(refusal.detail, Some(json!({"provider": "magic-context"})));
    assert_eq!(mc.calls_to("transform.hook").len(), 1);
    let reference = owner().session_ref().unwrap();
    let (session, sends, runs) = f
        .runner
        .store
        .read(&reference, |tx| {
            Ok((
                tx.session::<Value>()?,
                tx.sends::<Value>()?,
                tx.runs::<Value>()?,
            ))
        })
        .unwrap();
    assert!(session.is_none(), "{session:?}");
    assert!(sends.is_empty(), "{sends:?}");
    assert!(runs.is_empty(), "{runs:?}");
    assert!(f
        .runner
        .store
        .events_after(&reference, None, 100)
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn first_send_without_pre_user_calls_no_transform_provider() {
    let f = fixture();
    let mc = Arc::new(Mc::default());
    attach_to_runner(&f.runner, &f.store, &mc);
    f.call(
        &owner(),
        "session.send",
        json!({"prompt": "child prompt", "send_id": "first", "plan": worker_plan()}),
    )
    .await
    .unwrap();
    assert!(mc.calls_to("transform.declare").is_empty());
    assert!(mc.calls_to("transform.hook").is_empty());
    assert_eq!(stored_prompts(&f), [json!("child prompt")]);
    f.handover_finished(&owner().session_ref().unwrap()).await;
}

#[tokio::test]
async fn first_send_pre_user_retry_does_not_call_the_hook_again() {
    let f = fixture();
    let (mc, plan) = subscribing(&f, "refuse");
    let send = json!({"prompt": "hello", "send_id": "first", "plan": plan});
    f.call(&owner(), "session.send", send.clone())
        .await
        .unwrap();
    f.call(&owner(), "session.send", send.clone())
        .await
        .unwrap();
    f.handover_finished(&owner().session_ref().unwrap()).await;
    f.call(&owner(), "session.send", send).await.unwrap();
    assert_eq!(mc.calls_to("transform.hook").len(), 1);
    assert_eq!(stored_prompts(&f).len(), 1);
}

#[tokio::test]
async fn a_send_retries_when_its_own_follow_applies_a_changed_pre_user_item() {
    let f = fixture();
    let (mc, mut plan) = subscribing(&f, "refuse");
    f.provider
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), "old system".into());
    let binding = owner();
    let reference = binding.session_ref().unwrap();
    f.call(
        &binding,
        "session.send",
        json!({"prompt": "first", "send_id": "first", "plan": plan}),
    )
    .await
    .unwrap();
    f.handover_finished(&reference).await;

    // Change the system text too, so the transform's plan takes effect at an
    // idle boundary, not on the refresh while the first run is active.
    f.provider
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), "new system".into());
    plan["step_transform_items"][0]["params"] = json!({"variant": "new"});
    f.runner
        .refresh(
            &binding,
            &json!({"plan": plan, "policy": "immediately", "generation": 1}),
        )
        .await
        .unwrap();
    f.host.answer(&f.host.only(), "done");
    f.observe(&reference).await;
    let before = f.runner.session(&reference).unwrap().unwrap();
    assert!(before.change.pending.is_some());
    assert!(before.step_items[0].params.is_empty());

    let error = f
        .runner
        .send(&binding, send("not under the old hook", "second"))
        .await
        .unwrap_err();
    assert_eq!(error.code, errors::TRANSIENT);
    let after = f.runner.session(&reference).unwrap().unwrap();
    assert_eq!(after.step_items[0].params["variant"], "new");
    assert_eq!(mc.calls_to("transform.hook").len(), 2);
    assert_eq!(stored_prompts(&f).len(), 1);
    assert_eq!(
        f.runner
            .store
            .read(&reference, |tx| tx.run_summaries::<Value>())
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn first_send_pre_user_unavailable_pass_stores_the_original_prompt() {
    let f = fixture();
    let (mc, plan) = subscribing(&f, "pass");
    *mc.hook_answer.lock().unwrap() = None;
    f.call(
        &owner(),
        "session.send",
        json!({"prompt": "hello", "send_id": "first", "plan": plan}),
    )
    .await
    .unwrap();
    assert_eq!(mc.calls_to("transform.hook").len(), 1);
    assert_eq!(stored_prompts(&f), [json!("hello")]);
    f.handover_finished(&owner().session_ref().unwrap()).await;
}
