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
