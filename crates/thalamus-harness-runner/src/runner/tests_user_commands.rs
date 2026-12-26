//! Late results a session's tool providers keep for the module.
use super::*;
use crate::runner::stand_in::{fixture, owner, Fixture};

/// A plan whose tool items name `providers`, each with no tools.
fn plan(providers: &[&str]) -> Value {
    let mut canonical = providers.to_vec();
    canonical.sort();
    let composition = json!({"providers":canonical.iter().map(|p| json!({"provider":p,"tools":[]})).collect::<Vec<_>>(),"step_transform_items":[]});
    json!({"tool_items":providers.iter().map(|p| json!({"provider":p,"preset":"default","params":{}})).collect::<Vec<_>>(),
        "system_text_items":[],"step_transform_items":[],"composition_digest":cortexkit_role_tool_provider::catalog::composition_digest(&composition).unwrap(),"composition":composition})
}

async fn admit(f: &Fixture, plan: Value) -> Result<Value, Refusal> {
    let mut request = send("ordinary prompt", "start");
    request["plan"] = plan;
    f.call(&owner(), ops::SESSION_SEND, request).await
}

fn describe(f: &Fixture, provider: &str, extra_ops: &[&str]) {
    let mut ops = cortexkit_role_tool_provider::REQUIRED_OPS.to_vec();
    ops.extend_from_slice(extra_ops);
    f.provider.role_descriptions.lock().unwrap().insert(
        provider.into(),
        json!({"result": {"majors": [{"version": "tool-provider/v1", "stability": "stable", "ops": ops}],
            "implementation_version": "test"}}),
    );
}

#[tokio::test(start_paused = true)]
async fn a_hosted_plan_provider_without_both_late_results_ops_gets_no_idle_route() {
    let f = fixture();
    describe(&f, "magic-context", &[]);
    describe(&f, "aft", &["late_results"]);
    admit(&f, plan(&["magic-context", "aft"])).await.unwrap();
    f.provider.opened.lock().unwrap().clear();
    f.provider.requests.lock().unwrap().clear();

    f.runner.sweep().await;
    // Let both readers pass their first idle deadline as well as their initial read.
    tokio::time::sleep(std::time::Duration::from_secs(125)).await;
    let snapshot = crate::native_tools::late_stream_snapshot(&f.ledger);
    for provider in ["magic-context", "aft"] {
        assert!(snapshot["providers"][provider]["reads"].as_u64().unwrap() >= 2);
    }
    let opened = f.provider.opened.lock().unwrap();
    assert!(
        opened.is_empty(),
        "idle feed opened a provider route: {opened:?}"
    );
    let requests = f.provider.requests.lock().unwrap();
    assert!(!requests
        .iter()
        .any(|(_, body)| body["name"] == "late_results"));
}

#[tokio::test(start_paused = true)]
async fn a_hosted_plan_provider_with_an_unreadable_description_still_gets_an_idle_read() {
    let f = fixture();
    f.provider
        .role_descriptions
        .lock()
        .unwrap()
        .insert("magic-context".into(), json!({"majors": []}));
    admit(&f, plan(&["magic-context"])).await.unwrap();
    f.runner.sweep().await;
    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    assert!(f
        .provider
        .requests
        .lock()
        .unwrap()
        .iter()
        .any(|(module, body)| { module == "magic-context" && body["name"] == "late_results" }));
}

/// A declaring provider's feed drains even with no call or command waiting. A provider keeps an
/// entry until the module acknowledges it, also one for a call nobody waits for any more
/// (the module restarted, or the call gave up). Each entry is stored and the page
/// acknowledged, so the provider can erase it.
#[tokio::test]
async fn a_hosted_sessions_provider_feeds_are_drained_with_nothing_waiting() {
    let f = fixture();
    describe(&f, "magic-context", &["late_results", "late_results.ack"]);
    admit(&f, plan(&["magic-context"])).await.unwrap();
    for i in 0..3 {
        f.provider
            .late
            .lock()
            .unwrap()
            .push(json!({"kind":"result","event_id":format!("old-{i}"),
            "call_key":format!("gone-{i}"),"custodian":format!("reserved:{}", crate::MODULE_ID),
            "result":{"content":[]}}));
    }
    f.runner.sweep().await;
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while !f
            .provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .any(|(module, body)| {
                module == "magic-context"
                    && body["name"] == "late_results.ack"
                    && body["arguments"]["through"]["seq"] == 3
            })
        {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the feed wasn't read and acknowledged");
    for i in 0..3 {
        assert_eq!(
            f.runner
                .ledger
                .lock()
                .unwrap()
                .late_entries("magic-context", &format!("gone-{i}"))
                .unwrap()
                .len(),
            1,
            "an entry nobody waits for is stored until it expires"
        );
    }
}

/// The hour that a command's result is waited for can pass while the computer sleeps, with the
/// result in the provider's feed since before that. The feed is read once more before the
/// command is given up.
#[tokio::test]
async fn a_command_whose_hour_passed_in_a_sleep_still_takes_the_result_in_the_feed() {
    use crate::runner::user_commands::Invocation;
    for arrived in [true, false] {
        let f = fixture();
        describe(&f, "magic-context", &["late_results", "late_results.ack"]);
        admit(&f, plan(&["magic-context"])).await.unwrap();
        let reference = owner().session_ref().unwrap();
        let now = f.runner.now();
        let accepted = json!({"state":"accepted", "text":"working"});
        let record: Invocation = serde_json::from_value(json!({
            "invocation_id":"slept", "call_key":"uc_slept", "provider":"magic-context",
            "first":accepted, "latest":accepted, "forwarded":true, "progress":[], "seen":[],
            "started_ms":now, "next_pull_ms":now, "terminal_ms":null
        }))
        .unwrap();
        f.runner
            .store
            .write(&reference, |tx| tx.put_user_command(&record))
            .unwrap();
        if arrived {
            f.provider.late.lock().unwrap().push(
                json!({"kind":"result", "event_id":"finished", "call_key":"uc_slept",
                "custodian":format!("reserved:{}", crate::MODULE_ID),
                "result":{"state":"done", "text":"the finished result"}}),
            );
        }
        f.clock
            .fetch_add(2 * 60 * 60 * 1000, std::sync::atomic::Ordering::SeqCst);
        let session = f.runner.session(&reference).unwrap().unwrap();
        f.runner
            .poll_user_commands(&reference, &session)
            .await
            .unwrap();
        let ended = tokio::time::timeout(std::time::Duration::from_secs(20), async {
            loop {
                let record: Option<Invocation> = f
                    .runner
                    .store
                    .snapshot(&reference, |tx| tx.user_command_key("uc_slept"))
                    .unwrap();
                let record = record.unwrap();
                if record.terminal_ms.is_some() {
                    return serde_json::to_value(record).unwrap();
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the command stayed open");
        let state = if arrived { "done" } else { "outcome_unknown" };
        assert_eq!(ended["latest"]["state"], state, "{ended}");
    }
}

/// The provider is only just coming back when the computer wakes. A look that couldn't be made
/// doesn't say that no result arrived.
#[tokio::test(start_paused = true)]
async fn a_command_is_not_given_up_while_its_feed_cannot_be_read() {
    use crate::runner::user_commands::Invocation;
    let f = fixture();
    describe(&f, "magic-context", &["late_results", "late_results.ack"]);
    admit(&f, plan(&["magic-context"])).await.unwrap();
    let reference = owner().session_ref().unwrap();
    let now = f.runner.now();
    let accepted = json!({"state":"accepted", "text":"working"});
    let record: Invocation = serde_json::from_value(json!({
        "invocation_id":"slept", "call_key":"uc_slept", "provider":"magic-context",
        "first":accepted, "latest":accepted, "forwarded":true, "progress":[], "seen":[],
        "started_ms":now, "next_pull_ms":now, "terminal_ms":null
    }))
    .unwrap();
    let store = &f.runner.store;
    store
        .write(&reference, |tx| tx.put_user_command(&record))
        .unwrap();
    f.provider.late.lock().unwrap().push(
        json!({"kind":"result", "event_id":"finished", "call_key":"uc_slept",
        "custodian":format!("reserved:{}", crate::MODULE_ID),
        "result":{"state":"done", "text":"the finished result"}}),
    );
    let away = std::sync::Arc::new(tokio::sync::Semaphore::new(0));
    let gates = &f.provider.pull_gates;
    gates
        .lock()
        .unwrap()
        .insert("magic-context".into(), away.clone());
    let look = async || {
        f.clock
            .fetch_add(2 * 60 * 60 * 1000, std::sync::atomic::Ordering::SeqCst);
        let session = f.runner.session(&reference).unwrap().unwrap();
        f.runner
            .poll_user_commands(&reference, &session)
            .await
            .unwrap();
        tokio::time::sleep(std::time::Duration::from_secs(20)).await;
        let record: Option<Invocation> = store
            .snapshot(&reference, |tx| tx.user_command_key("uc_slept"))
            .unwrap();
        serde_json::to_value(record.unwrap()).unwrap()
    };
    let waiting = look().await;
    assert_eq!(waiting["latest"]["state"], "accepted", "{waiting}");
    assert_eq!(waiting["terminal_ms"], Value::Null, "{waiting}");
    away.add_permits(100);
    let ended = look().await;
    assert_eq!(ended["latest"]["state"], "done", "{ended}");
}
