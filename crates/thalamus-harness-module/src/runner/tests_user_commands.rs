use super::*;
#[path = "tests_user_command_crash.rs"]
mod crash;
#[path = "tests_user_command_liveness.rs"]
mod liveness;
#[path = "tests_user_command_policy.rs"]
mod policy;
#[path = "tests_user_command_removals.rs"]
mod removals;

fn plan(providers: &[&str], interactive: Option<Value>) -> Value {
    let mut canonical = providers.to_vec();
    canonical.sort();
    let composition = json!({"providers":canonical.iter().map(|p| json!({"provider":p,"tools":[]})).collect::<Vec<_>>(),"step_transform_items":[]});
    let mut plan = json!({"tool_items":providers.iter().map(|p| json!({"provider":p,"preset":"default","params":{}})).collect::<Vec<_>>(),
        "system_text_items":[],"step_transform_items":[],"composition_digest":cortexkit_role_tool_provider::catalog::composition_digest(&composition).unwrap(),"composition":composition});
    if let Some(value) = interactive {
        plan["interactive"] = value;
    }
    plan
}
fn command() -> Value {
    json!({"name":"ctx-status","description":"Context status","argument_hint":"raw text"})
}
async fn admit(f: &Fixture, plan: Value) -> Result<Value, Refusal> {
    let mut request = send("ordinary prompt", "start");
    request["plan"] = plan;
    f.call(&owner(), ops::SESSION_SEND, request).await
}
fn invoke(id: &str) -> Value {
    json!({"session_ref":owner().session_ref().unwrap(),"command":"ctx-status","input":"  raw\n雪 \"x\"  ","invocation_id":id})
}
fn status(key: &Value) -> Value {
    json!({"session_ref":owner().session_ref().unwrap(),"call_key":key})
}
fn install(f: &Fixture) {
    f.provider
        .commands
        .lock()
        .unwrap()
        .insert("magic-context".into(), json!([command()]));
}
fn invocations(f: &Fixture) -> Vec<Value> {
    f.provider
        .requests
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, b)| b["name"] == "user_command.invoke")
        .map(|(_, b)| b.clone())
        .collect()
}

async fn drain_pulls(f: &Fixture) {
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        f.runner.command_tasks.idle(),
    )
    .await
    .unwrap();
}

async fn ready_status(f: &Fixture, key: &Value) -> Result<Value, Refusal> {
    f.call(&owner(), ops::SESSION_USER_COMMAND_STATUS, status(key))
        .await?;
    drain_pulls(f).await;
    f.call(&owner(), ops::SESSION_USER_COMMAND_STATUS, status(key))
        .await
}

#[tokio::test]
async fn user_commands_freeze_exact_catalog_and_preserve_absence() {
    let f = fixture();
    install(&f);
    admit(&f, plan(&["magic-context"], None)).await.unwrap();
    let baseline = f
        .call(&owner(), ops::SESSION_BASELINE, json!({}))
        .await
        .unwrap();
    assert_eq!(
        baseline["baseline"]["user_commands"],
        json!([{"provider":"magic-context","name":"ctx-status","description":"Context status","argument_hint":"raw text"}])
    );
    assert_eq!(baseline["baseline"]["tool_names"], json!([]));
    f.provider.commands.lock().unwrap().clear();
    f.call(&owner(), ops::SESSION_USER_COMMAND, invoke("frozen"))
        .await
        .unwrap();
    assert_eq!(
        invocations(&f).len(),
        1,
        "catalog changes cannot change frozen commands"
    );
    let absent = fixture();
    admit(&absent, plan(&["magic-context"], None))
        .await
        .unwrap();
    let baseline = absent
        .call(&owner(), ops::SESSION_BASELINE, json!({}))
        .await
        .unwrap();
    assert!(baseline["baseline"].get("user_commands").is_none());
}

#[tokio::test]
async fn user_commands_malformed_catalog_refuses_by_name() {
    for bad in [
        Value::Null,
        json!({}),
        json!([{"name":"Bad","description":"bad"}]),
        json!([{"name":"ctx-status"}]),
        json!([command(), command()]),
    ] {
        let f = fixture();
        f.provider
            .commands
            .lock()
            .unwrap()
            .insert("magic-context".into(), bad);
        let error = admit(&f, plan(&["magic-context"], None)).await.unwrap_err();
        assert_eq!(error.code, errors::FETCH_UNAVAILABLE);
        assert!(error.detail.unwrap()["provider_code"]
            .as_str()
            .unwrap()
            .starts_with("user_commands"));
        assert_eq!(f.sessions_written(), 0);
    }
    for bad in [Value::Null, json!("false"), json!(0)] {
        let f = fixture();
        let error = admit(&f, plan(&["magic-context"], Some(bad)))
            .await
            .unwrap_err();
        assert_eq!(error.detail.unwrap()["field"], "plan.interactive");
    }
}

#[tokio::test]
async fn user_commands_interactive_refusal() {
    let mut f = fixture();
    install(&f);
    admit(&f, plan(&["magic-context"], Some(json!(false))))
        .await
        .unwrap();
    f.restart();
    let baseline = f
        .call(&owner(), ops::SESSION_BASELINE, json!({}))
        .await
        .unwrap();
    assert!(baseline["baseline"].get("user_commands").is_none());
    for name in ["ctx-status", "not-frozen"] {
        let mut request = invoke("refuse");
        request["command"] = json!(name);
        assert_eq!(
            f.call(&owner(), ops::SESSION_USER_COMMAND, request)
                .await
                .unwrap_err()
                .code,
            errors::NO_PERSON
        );
    }
    assert!(invocations(&f).is_empty());
}

#[tokio::test]
async fn user_commands_collision_refusal() {
    let f = fixture();
    install(&f);
    f.provider
        .commands
        .lock()
        .unwrap()
        .insert("aft".into(), json!([command()]));
    let result = admit(&f, plan(&["magic-context", "aft"], None)).await;
    assert!(
        result.is_err(),
        "a cross-provider command collision must refuse admission"
    );
    let error = result.unwrap_err();
    assert_eq!(error.code, errors::USER_COMMAND_COLLISION);
    assert_eq!(
        error.detail.unwrap(),
        json!({"name":"ctx-status","providers":["magic-context","aft"]})
    );
    assert_eq!(f.sessions_written(), 0);
    assert!(invocations(&f).is_empty());
}

#[tokio::test]
async fn user_commands_forward_once_raw_attested_and_survive_restart() {
    let mut f = fixture();
    install(&f);
    admit(&f, plan(&["magic-context"], None)).await.unwrap();
    let first = f
        .call(&owner(), ops::SESSION_USER_COMMAND, invoke("one"))
        .await
        .unwrap();
    let binding = owner();
    let (a, b) = tokio::join!(
        f.call(&binding, ops::SESSION_USER_COMMAND, invoke("one")),
        f.call(&binding, ops::SESSION_USER_COMMAND, invoke("one"))
    );
    assert_eq!(a.unwrap(), first);
    assert_eq!(b.unwrap(), first);
    f.restart();
    assert_eq!(
        f.call(&owner(), ops::SESSION_USER_COMMAND, invoke("one"))
            .await
            .unwrap(),
        first
    );
    let calls = invocations(&f);
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0]["arguments"]["input"], "  raw\n雪 \"x\"  ");
    assert_eq!(calls[0]["invocation_id"], "one");
    assert_eq!(calls[0]["call_key"], first["call_key"]);
    let opens = f.provider.opened.lock().unwrap();
    let route = opens.last().unwrap();
    assert_eq!(route.0, "magic-context");
    assert_eq!(route.1.as_deref(), Some("s1"));
    assert_eq!(route.2.owner, principal("prefrontal-core"));
    assert_eq!(route.2.scope_ref, "agent-scope");
    assert_eq!(route.2.epoch, 1);
}

#[tokio::test]
async fn user_commands_admission_owner_only() {
    let f = fixture();
    install(&f);
    let mut plan = plan(&["magic-context"], None);
    plan["senders"] = json!([{"module":"aft"}]);
    admit(&f, plan).await.unwrap();
    let answer = f
        .call(&owner(), ops::SESSION_USER_COMMAND, invoke("owner"))
        .await
        .unwrap();
    for mut caller in [binding_as("magic-context"), binding_as("aft"), stranger()] {
        caller.role_versions = Some(std::collections::BTreeMap::from([(
            "llm-runner".into(),
            "v1".into(),
        )]));
        for (method, params) in [
            (ops::SESSION_USER_COMMAND, invoke("other")),
            (
                ops::SESSION_USER_COMMAND_STATUS,
                status(&answer["call_key"]),
            ),
        ] {
            let result = f.call(&caller, method, params).await;
            assert!(result.is_err(), "{method} admitted a non-owner");
            assert_eq!(result.unwrap_err().code, errors::SCOPE_OWNER_MISMATCH);
            assert_eq!(
                f.call(&caller, method, json!({"malformed":true}))
                    .await
                    .unwrap_err()
                    .code,
                errors::SCOPE_OWNER_MISMATCH
            );
        }
    }
    assert_eq!(invocations(&f).len(), 1);
}

#[tokio::test]
async fn user_commands_replies_never_reach_session_read() {
    let f = fixture();
    install(&f);
    admit(&f, plan(&["magic-context"], None)).await.unwrap();
    let before = f
        .call(&owner(), ops::SESSION_READ, json!({}))
        .await
        .unwrap();
    let events_before = f
        .runner
        .store
        .read(&owner().session_ref().unwrap(), |tx| {
            tx.user_commands::<Value>()
        })
        .unwrap();
    assert!(events_before.is_empty());
    let rows = f.host.session(|s| s.rows.clone());
    let requests = f.host.session(|s| s.model_requests);
    let answer = f
        .call(&owner(), ops::SESSION_USER_COMMAND, invoke("isolated"))
        .await
        .unwrap();
    assert_eq!(answer["reply"]["text"], "private reply");
    f.call(
        &owner(),
        ops::SESSION_USER_COMMAND_STATUS,
        status(&answer["call_key"]),
    )
    .await
    .unwrap();
    let after = f
        .call(&owner(), ops::SESSION_READ, json!({}))
        .await
        .unwrap();
    assert_eq!(
        after, before,
        "user-command replies leaked into session.read"
    );
    assert_eq!(f.host.session(|s| s.rows.clone()), rows);
    assert_eq!(f.host.session(|s| s.model_requests), requests);
    let serialized =
        serde_json::to_string(&f.runner.session(&owner().session_ref().unwrap()).unwrap()).unwrap();
    assert!(!serialized.contains("private reply"));
}

/// The module reads the late-results feed of every provider a hosted session's plan
/// names from the first sweep on, with no call or command waiting: a provider keeps an
/// entry until the module acknowledges it, also one for a call nobody waits for any more
/// (the module restarted, or the call gave up). Each entry is stored and the page
/// acknowledged, so the provider can erase it.
#[tokio::test]
async fn a_hosted_sessions_provider_feeds_are_drained_with_nothing_waiting() {
    let f = fixture();
    admit(&f, plan(&["magic-context"], None)).await.unwrap();
    for i in 0..3 {
        f.provider
            .late
            .lock()
            .unwrap()
            .push(json!({"kind":"result","event_id":format!("old-{i}"),
            "call_key":format!("gone-{i}"),"result":{"content":[]}}));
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

#[tokio::test]
async fn user_commands_progress_order_bounds_terminal_and_retention() {
    let mut f = fixture();
    install(&f);
    f.provider.command_replies.lock().unwrap().insert(
        "ctx-status".into(),
        json!({"state":"accepted","text":"private first","job":"job-1"}),
    );
    admit(&f, plan(&["magic-context"], None)).await.unwrap();
    let before = f
        .call(&owner(), ops::SESSION_READ, json!({}))
        .await
        .unwrap();
    let answer = f
        .call(&owner(), ops::SESSION_USER_COMMAND, invoke("job"))
        .await
        .unwrap();
    let key = &answer["call_key"];
    assert_eq!(answer["reply"]["job"], "job-1");
    for i in 0..25 {
        f.provider.late.lock().unwrap().push(json!({"kind":"progress","event_id":format!("progress-{i}"),"call_key":key,"text":format!("progress-{i}")}));
    }
    let status_before = f
        .call(&owner(), ops::SESSION_USER_COMMAND_STATUS, status(key))
        .await
        .unwrap();
    assert_eq!(status_before["progress"], json!([]));
    f.clock.fetch_add(5000, Ordering::SeqCst);
    f.runner.sweep().await;
    drain_pulls(&f).await;
    f.restart();
    let progress = f
        .call(&owner(), ops::SESSION_USER_COMMAND_STATUS, status(key))
        .await
        .unwrap();
    assert_eq!(
        progress["progress"],
        json!((5..25).map(|i| format!("progress-{i}")).collect::<Vec<_>>())
    );
    assert_eq!(progress["state"], "accepted");
    assert_eq!(progress["text"], "private first");
    let pulls = f
        .provider
        .requests
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, b)| b["name"] == "late_results")
        .count();
    // The module's own first read of the feed, at the first status call, took all 25
    // entries in one page, and the one pull read the feed once more.
    assert_eq!(pulls, 2);
    for i in 0..3 {
        f.provider.late.lock().unwrap().push(json!({"kind":"progress","event_id":format!("large-{i}"),"call_key":key,"text":"雪".repeat(10000)}));
    }
    f.clock.fetch_add(5000, Ordering::SeqCst);
    let bounded = ready_status(&f, key).await.unwrap();
    assert_eq!(bounded["progress"].as_array().unwrap().len(), 2);
    assert!(
        bounded["progress"]
            .as_array()
            .unwrap()
            .iter()
            .map(|t| t.as_str().unwrap().len())
            .sum::<usize>()
            <= 65536
    );
    f.provider.late.lock().unwrap().push(json!({"kind":"result","event_id":"done","call_key":key,"result":{"state":"done","text":"private final"}}));
    f.clock.fetch_add(5000, Ordering::SeqCst);
    let terminal = ready_status(&f, key).await.unwrap();
    assert_eq!(terminal["state"], "done");
    assert_eq!(terminal["text"], "private final");
    assert_eq!(
        f.call(&owner(), ops::SESSION_USER_COMMAND, invoke("job"))
            .await
            .unwrap(),
        answer
    );
    assert_eq!(invocations(&f).len(), 1);
    assert_eq!(
        f.call(&owner(), ops::SESSION_READ, json!({}))
            .await
            .unwrap(),
        before
    );
    f.clock.fetch_add(24 * 60 * 60 * 1000 - 1, Ordering::SeqCst);
    assert!(f
        .call(&owner(), ops::SESSION_USER_COMMAND_STATUS, status(key))
        .await
        .is_ok());
    f.clock.fetch_add(1, Ordering::SeqCst);
    assert_eq!(
        f.call(&owner(), ops::SESSION_USER_COMMAND_STATUS, status(key))
            .await
            .unwrap_err()
            .code,
        errors::UNKNOWN_INVOCATION
    );
}

#[tokio::test]
async fn user_commands_hour_timeout_end_and_uncertain_forward_never_retry() {
    let f = fixture();
    install(&f);
    f.provider.command_replies.lock().unwrap().insert(
        "ctx-status".into(),
        json!({"state":"accepted","text":"working","job":"j"}),
    );
    admit(&f, plan(&["magic-context"], None)).await.unwrap();
    let answer = f
        .call(&owner(), ops::SESSION_USER_COMMAND, invoke("timeout"))
        .await
        .unwrap();
    f.clock.fetch_add(60 * 60 * 1000, Ordering::SeqCst);
    let timed_out = f
        .call(
            &owner(),
            ops::SESSION_USER_COMMAND_STATUS,
            status(&answer["call_key"]),
        )
        .await
        .unwrap();
    let timed_out: cortexkit_role_llm_runner::user_commands::UserCommandStatus =
        serde_json::from_value(timed_out).unwrap();
    assert!(timed_out.is_outcome_unknown());
    assert!(timed_out.text.contains("one hour"));
    f.provider
        .down
        .lock()
        .unwrap()
        .insert("magic-context".into());
    let uncertain = f
        .call(&owner(), ops::SESSION_USER_COMMAND, invoke("lost"))
        .await
        .unwrap();
    assert_eq!(
        uncertain["reply"]["state"],
        cortexkit_role_llm_runner::user_commands::OUTCOME_UNKNOWN
    );
    f.provider.down.lock().unwrap().clear();
    assert_eq!(
        f.call(&owner(), ops::SESSION_USER_COMMAND, invoke("lost"))
            .await
            .unwrap(),
        uncertain
    );
    assert_eq!(invocations(&f).len(), 2);
    f.runner.erase(&owner()).await.unwrap();
    assert_eq!(
        f.runner
            .store
            .read(&owner().session_ref().unwrap(), |tx| tx
                .user_commands::<Value>())
            .unwrap()
            .len(),
        0
    );
}

#[tokio::test(start_paused = true)]
async fn user_commands_unanswered_reservations_replay_unknown_after_timeout_or_crash() {
    for crash in [false, true] {
        let mut f = fixture();
        install(&f);
        admit(&f, plan(&["magic-context"], None)).await.unwrap();
        *f.provider.command_delay_ms.lock().unwrap() = 3000;
        if crash {
            let runner = f.runner.clone();
            let body = json!({"method":ops::SESSION_USER_COMMAND,"params":invoke("uncertain")})
                .to_string();
            let task =
                tokio::spawn(async move { runner.dispatch(&owner(), body.as_bytes()).await });
            tokio::time::timeout(std::time::Duration::from_secs(1), async {
                while invocations(&f).is_empty() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            task.abort();
            assert!(task.await.unwrap_err().is_cancelled());
            f.runner.command_tasks.abort_invocations();
        } else {
            assert_eq!(
                f.call(&owner(), ops::SESSION_USER_COMMAND, invoke("uncertain"))
                    .await
                    .unwrap()["reply"]["state"],
                cortexkit_role_llm_runner::user_commands::OUTCOME_UNKNOWN
            );
        }
        *f.provider.command_delay_ms.lock().unwrap() = 0;
        f.restart();
        let unknown = f
            .call(&owner(), ops::SESSION_USER_COMMAND, invoke("uncertain"))
            .await
            .unwrap();
        let reply: cortexkit_role_llm_runner::user_commands::UserCommandAnswer =
            serde_json::from_value(unknown.clone()).unwrap();
        assert!(reply.reply.is_outcome_unknown());
        let held: Vec<Value> = f
            .runner
            .store
            .read(&owner().session_ref().unwrap(), |tx| tx.user_commands())
            .unwrap();
        assert_eq!(
            held[0]["first"]["state"],
            cortexkit_role_llm_runner::user_commands::OUTCOME_UNKNOWN
        );
        assert!(held[0]["terminal_ms"].is_u64());
        assert!(reply.reply.text.contains("may have run"));
        let key = unknown["call_key"].clone();
        for elapsed in [0, 60 * 60 * 1000, 23 * 60 * 60 * 1000 - 1] {
            f.clock.fetch_add(elapsed, Ordering::SeqCst);
            f.runner.sweep().await;
            assert_eq!(
                f.call(&owner(), ops::SESSION_USER_COMMAND, invoke("uncertain"))
                    .await
                    .unwrap(),
                unknown
            );
            let status: cortexkit_role_llm_runner::user_commands::UserCommandStatus =
                serde_json::from_value(
                    f.call(&owner(), ops::SESSION_USER_COMMAND_STATUS, status(&key))
                        .await
                        .unwrap(),
                )
                .unwrap();
            assert!(status.is_outcome_unknown());
            assert_eq!(status.text, reply.reply.text);
        }
        f.clock.fetch_add(1, Ordering::SeqCst);
        assert_eq!(
            f.call(&owner(), ops::SESSION_USER_COMMAND_STATUS, status(&key))
                .await
                .unwrap_err()
                .code,
            errors::UNKNOWN_INVOCATION
        );
        assert_eq!(
            invocations(&f).len(),
            1,
            "an uncertain action must never be forwarded twice"
        );
    }
}

#[tokio::test]
async fn user_commands_named_refusals_and_open_reply_state() {
    let f = fixture();
    install(&f);
    admit(&f, plan(&["magic-context"], None)).await.unwrap();
    let mut unknown = invoke("bad");
    unknown["command"] = json!("missing");
    let error = f
        .call(&owner(), ops::SESSION_USER_COMMAND, unknown)
        .await
        .unwrap_err();
    assert_eq!(error.code, errors::UNKNOWN_USER_COMMAND);
    assert_eq!(error.detail.unwrap(), json!({"command":"missing"}));
    assert_eq!(
        f.call(
            &owner(),
            ops::SESSION_USER_COMMAND_STATUS,
            status(&json!("not-held"))
        )
        .await
        .unwrap_err()
        .code,
        errors::UNKNOWN_INVOCATION
    );
    let mut long = invoke("long");
    long["input"] = json!("雪".repeat(1366));
    assert_eq!(
        f.call(&owner(), ops::SESSION_USER_COMMAND, long)
            .await
            .unwrap_err()
            .detail
            .unwrap()["field"],
        "input"
    );
    assert!(invocations(&f).is_empty());
    f.provider.command_replies.lock().unwrap().insert(
        "ctx-status".into(),
        json!({"state":"future-state","text":"still readable"}),
    );
    let answer = f
        .call(&owner(), ops::SESSION_USER_COMMAND, invoke("future"))
        .await
        .unwrap();
    let latest = f
        .call(
            &owner(),
            ops::SESSION_USER_COMMAND_STATUS,
            status(&answer["call_key"]),
        )
        .await
        .unwrap();
    assert_eq!(latest["state"], "future-state");
    assert_eq!(latest["text"], "still readable");
}

#[tokio::test]
async fn user_commands_expiry_tombstone_erases_bodies_before_host_deletion() {
    let f = fixture();
    install(&f);
    f.provider.command_replies.lock().unwrap().insert(
        "ctx-status".into(),
        json!({"state":"accepted","text":"private retained first","job":"private retained job"}),
    );
    let mut first = send("ordinary prompt", "start");
    first["plan"] = plan(&["magic-context"], None);
    first["retention"] = json!(1);
    f.call(&owner(), ops::SESSION_SEND, first).await.unwrap();
    let answer = f
        .call(&owner(), ops::SESSION_USER_COMMAND, invoke("retained"))
        .await
        .unwrap();
    f.provider.late.lock().unwrap().push(json!({"kind":"progress","event_id":"retained-event","call_key":answer["call_key"],"text":"private retained progress"}));
    // Exercise the real tombstone transaction directly: deletion of the host is
    // intentionally still outstanding when the command rows must be erased.
    let key = owner().session_ref().unwrap();
    let mut record = f.runner.session(&key).unwrap().unwrap();
    f.clock.fetch_add(5000, Ordering::SeqCst);
    f.runner.poll_user_commands(&key, &record).await.unwrap();
    drain_pulls(&f).await;
    let bodies: Vec<Value> = f.runner.store.read(&key, |tx| tx.user_commands()).unwrap();
    assert!(serde_json::to_string(&bodies)
        .unwrap()
        .contains("private retained"));
    *f.host.refuse_delete.lock().unwrap() = true;
    record.expired_at = None;
    f.runner.expire(&key, record).await.unwrap();
    let remaining: i64 = f
        .store
        .with_conn(|c| {
            c.query_row(
                "SELECT count(*) FROM harness_runner_user_command WHERE session_ref=?1",
                [&key],
                |r| r.get(0),
            )
        })
        .unwrap();
    assert_eq!(
        remaining, 0,
        "expiry left invocation, job, or progress bodies in the store"
    );
    assert!(!f.host.session(|s| s.deleted));
    assert!(f
        .runner
        .store
        .tombstone(&key, &f.runner.session(&key).unwrap().unwrap().lineage)
        .unwrap()
        .is_some());
}
