use super::*;
use crate::runner::causes::{tests::waits::record_case, with_causes_for_test};

async fn replies(rig: &Rig) -> Value {
    let status = rig.status("second").await;
    let run = status["run_id"].as_str().unwrap();
    json!({
        "run.status":rig.call("run.status", json!({"run_id":run})).await,
        "session.send_status":status,
        "session.head":rig.call("session.head", json!({})).await,
    })
}

async fn send_with_model(rig: &Rig) {
    rig.call(
        "session.send",
        json!({"send_id":"second", "prompt":"second",
        "wait_for_account":true, "model":model("model-a")}),
    )
    .await;
    rig.settle().await;
}

fn assert_send(replies: &Value, entry: Value) {
    let send = &replies["session.send_status"];
    assert_eq!(send["send_awaits"]["causes"], json!([entry]), "{send}");
    assert!(send.get("causes").is_none());
    if send["send_awaits"]["reason"] == "agent_asleep" {
        assert!(replies["session.head"].get("waiting_send").is_none());
    } else {
        assert_eq!(
            replies["session.head"]["waiting_send"]["awaits"],
            send["send_awaits"]
        );
    }
}

#[tokio::test]
async fn runner_causes_waits_send_plan_and_hold_explain_only_the_visible_wait() {
    let rig = Rig::new(OPENCODE2, false).await;
    rig.f.runner.set_session_holds(true);
    send_with_model(&rig).await;
    let before = replies(&rig).await;
    assert_eq!(before["session.send_status"]["send_awaits"], waits());
    let on = with_causes_for_test(replies(&rig)).await;
    assert_send(
        &on,
        json!({"code":"waits_for_plan","group":"wait","module":"llm-runner","started":"no",
        "values":{"provider":{"id":"anthropic"},"until":RESET}}),
    );
    record_case("send-plan-reset", &on);
    let mut legacy = on;
    for (op, pointer) in [
        ("session.send_status", "/send_awaits"),
        ("session.head", "/waiting_send/awaits"),
    ] {
        legacy[op]
            .pointer_mut(pointer)
            .unwrap()
            .as_object_mut()
            .unwrap()
            .remove("causes");
    }
    assert_eq!(
        serde_json::to_vec(&legacy).unwrap(),
        serde_json::to_vec(&before).unwrap()
    );

    let before_describe = rig.call("role.describe", json!({})).await;
    let after_describe = with_causes_for_test(rig.call("role.describe", json!({}))).await;
    assert!(!before_describe["capabilities"]
        .as_array()
        .unwrap()
        .contains(&json!("causes")));
    assert!(after_describe["capabilities"]
        .as_array()
        .unwrap()
        .contains(&json!("causes")));

    rig.call(
        "session.hold",
        json!({"on":true,"rev":1,"reason":"agent_asleep"}),
    )
    .await;
    let held = with_causes_for_test(replies(&rig)).await;
    assert_send(
        &held,
        json!({"code":"chat_on_hold","group":"wait","module":"llm-runner","started":"no"}),
    );
    assert_eq!(held["run.status"]["awaits"]["reason"], "agent_asleep");
    assert_eq!(
        held["run.status"]["causes"],
        held["session.send_status"]["send_awaits"]["causes"]
    );
    record_case("chat-on-hold", &held);

    // The reason of a hold is an open word: one that this build doesn't know is a hold, too.
    rig.call(
        "session.hold",
        json!({"on":true,"rev":2,"reason":"a_later_reason"}),
    )
    .await;
    let later = with_causes_for_test(replies(&rig)).await;
    assert_eq!(later["run.status"]["awaits"]["reason"], "a_later_reason");
    assert_eq!(later["run.status"]["causes"], held["run.status"]["causes"]);
}

#[tokio::test]
async fn runner_causes_waits_send_sign_in_distinguishes_a_refused_key() {
    use cortexkit_role_llm_runner::awaits::AwaitCause;
    let rig = Rig::new(OPENCODE2, false).await;
    rig.signed_out();
    send_with_model(&rig).await;
    let sign_in = with_causes_for_test(replies(&rig)).await;
    assert_send(
        &sign_in,
        json!({"code":"waits_for_sign_in","group":"sign_in","module":"llm-runner","started":"no",
        "values":{"provider":{"id":"anthropic"}}}),
    );
    record_case("sign-in", &sign_in);

    rig.f
        .runner
        .store
        .write(&rig.reference, |tx| {
            // A stored sign-in wait can distinguish a refused key.
            let send = crate::runner::plan_wait::waiting(tx)?.unwrap();
            let mut wait = *send.send_awaits.unwrap();
            wait.person = wait
                .person
                .map(|person| person.with_cause(AwaitCause::KeyRefused));
            tx.set_send_awaits(&send.send_id, Some(&wait))
        })
        .unwrap();
    let key = with_causes_for_test(replies(&rig)).await;
    assert_send(
        &key,
        json!({"code":"key_refused","group":"sign_in","module":"llm-runner","started":"no",
        "values":{"provider":{"id":"anthropic"}}}),
    );
    record_case("refused-key", &key);
}
