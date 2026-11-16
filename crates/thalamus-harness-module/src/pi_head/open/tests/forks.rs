//! Forks on a Pi head (`runner::fork::pi`), against the stand-in Pi: the module writes
//! the fork command to the head's Pi, and the test plays the extension's part, taking the
//! question and handing back the model's answer.
use super::*;
use crate::payer::report::Row;
use crate::runner::Refusal;
use cortexkit_role_llm_runner::{errors, ops};

const HEAD: &str = "fork-head";
const CALLER: &str = "prefrontal-core";

/// A Pi head on a journal of its own, attached by an extension that answers forks when
/// `forks`, adopted by core, with one finished turn stored and `CALLER` among its fork
/// callers. Answers its reference and the caller's binding.
async fn head(f: &Fixture, forks: bool) -> (String, crate::runner::Binding) {
    let file = f._dir.path().join(format!("{HEAD}.jsonl"));
    let header = json!({"type": "session", "version": 3, "id": HEAD,
        "timestamp": "2026-11-07T10:00:00.000Z", "cwd": "/project"});
    std::fs::write(&file, format!("{header}\n")).unwrap();
    let mut body = payload(HEAD);
    body["session_file"] = json!(file);
    body["launch"] = json!(launch_for_file(f, &file));
    if forks {
        body["forks"] = json!(1);
    }
    let (status, reply) = f
        .endpoint
        .exchange(&f.endpoint.boot, shim_v4::PI_OPEN, body)
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_ne!(reply["accepted"], false, "{reply}");
    let core = head_binding(HEAD, CALLER);
    let plan = head_plan(false, false, false);
    let identity = crate::runner::plan::identity(plan.as_object().unwrap()).unwrap();
    call_as(
        &f.endpoint.runner,
        &core,
        "session.adopt",
        json!({"send_id": format!("adopt:{identity}"), "plan": plan}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("session.adopt refused: {refusal:?}"));
    let reference = reference(HEAD);
    let mut answer = pi_reply("a1", 2);
    answer["parentId"] = json!("u1");
    let mut journal = std::fs::read_to_string(&file).unwrap();
    for line in [pi_user("u1", 1, "hello"), answer] {
        journal.push_str(&format!("{line}\n"));
    }
    std::fs::write(&file, journal).unwrap();
    head_request(&f.endpoint, HEAD, shim_v4::PI_WROTE, json!({}))
        .await
        .unwrap();
    store(f)
        .write(&reference, |tx| tx.put_fork_callers(&[CALLER.to_owned()]))
        .unwrap();
    (reference, core)
}

fn store(f: &Fixture) -> crate::runner::store::Store {
    crate::runner::store::Store::open(f.store.clone())
        .unwrap()
        .with_high_water(crate::high_water::test_handle(&f.store))
}

async fn prepare(f: &Fixture, core: &crate::runner::Binding) -> Result<String, Refusal> {
    let prepared = f
        .endpoint
        .runner
        .fork_call_for_test(core, ops::SESSION_FORK_PREPARE, json!({}))
        .await?;
    Ok(prepared["fork_id"].as_str().unwrap().to_owned())
}

/// Ask `question` on `fork_id` as ask `ask_id`, on a task of its own: the ask waits for
/// the answer the test hands in.
fn ask(
    f: &Fixture,
    core: &crate::runner::Binding,
    fork_id: &str,
    ask_id: &str,
    question: &str,
) -> tokio::task::JoinHandle<Result<Value, Refusal>> {
    let runner = f.endpoint.runner.clone();
    let core = core.clone();
    let params = json!({"fork_id": fork_id, "ask_id": ask_id, "question": question});
    tokio::spawn(async move {
        runner
            .fork_call_for_test(&core, ops::SESSION_FORK_ASK, params)
            .await
    })
}

/// The fork commands written to the stand-in Pi so far, as the `prompt` commands
/// themselves.
fn fork_commands(f: &Fixture) -> Vec<Value> {
    f.pi.commands
        .lock()
        .unwrap()
        .iter()
        .filter(|command| {
            command["message"]
                .as_str()
                .is_some_and(|text| text.starts_with("/thalamus-fork"))
        })
        .cloned()
        .collect()
}

/// Waits until `count` fork commands were written, and answers them.
async fn until_commands(f: &Fixture, count: usize) -> Vec<Value> {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        let commands = fork_commands(f);
        if commands.len() >= count {
            return commands;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "fork commands: {commands:?}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
}

async fn take(f: &Fixture, fork_id: &str, attempt: u64) -> Value {
    head_request(
        &f.endpoint,
        HEAD,
        shim_v4::PI_FORK_TAKE,
        json!({"fork_id": fork_id, "attempt": attempt}),
    )
    .await
    .unwrap()
}

/// Pi's `AssistantMessage` for a fork's request.
fn message(stop: &str, content: Value) -> Value {
    json!({"role": "assistant", "content": content, "stopReason": stop, "api": "anthropic-messages",
        "provider": "test", "model": "pi-model", "responseId": "msg_fork_answer", "timestamp": 5,
        "usage": {"input": 12, "output": 7, "cacheRead": 900, "cacheWrite": 30, "totalTokens": 949,
            "cost": {"input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "total": 0}}})
}

async fn answer(f: &Fixture, fork_id: &str, attempt: u64, message: Value) -> Value {
    head_request(
        &f.endpoint,
        HEAD,
        shim_v4::PI_FORK_ANSWER,
        json!({"fork_id": fork_id, "attempt": attempt, "message": message}),
    )
    .await
    .unwrap()
}

/// A prepared fork's question goes to the head's Pi as the fork command, a `prompt`
/// without `streamingBehavior`. The extension takes the question with what the request is
/// built from, and the answer it hands back is the ask's. The next question carries the
/// first question and its answer as the branch.
#[tokio::test]
async fn a_forks_question_goes_to_the_extension_and_its_answer_is_the_asks() {
    let f = fixture();
    let (_, core) = head(&f, true).await;
    let fork_id = prepare(&f, &core).await.unwrap();
    let asked = ask(&f, &core, &fork_id, "ask-1", "What is the plan?");
    let commands = until_commands(&f, 1).await;
    assert_eq!(
        commands[0],
        json!({"type": "prompt", "message": format!("/thalamus-fork {fork_id} 1"),
            "id": commands[0]["id"]}),
        "the command carries no streamingBehavior"
    );
    let taken = take(&f, &fork_id, 1).await;
    assert_eq!(taken["fork_id"], fork_id.as_str(), "{taken}");
    assert_eq!(taken["attempt"], 1);
    assert_eq!(taken["head"], HEAD);
    assert_eq!(taken["at"], "a1", "the head's newest entry at prepare");
    assert!(taken["session"]
        .as_str()
        .is_some_and(|session| session.starts_with("pi-fork-")));
    assert!(taken["based_at_ms"].as_u64().is_some_and(|at| at > 0));
    assert_eq!(
        taken["model"],
        json!({"provider": "test", "id": "pi-model"})
    );
    assert_eq!(taken["question"], "What is the plan?");
    assert_eq!(taken["branch"], json!([]));
    assert!(
        taken["max_tokens"].as_u64().is_some_and(|max| max <= 200),
        "no more than the model's own limit: {taken}"
    );
    let handed = answer(
        &f,
        &fork_id,
        1,
        message(
            "stop",
            json!([{"type": "thinking", "thinking": "hm"}, {"type": "text", "text": "Ship it."}]),
        ),
    )
    .await;
    assert_eq!(handed, json!({}));
    let reply = asked.await.unwrap().unwrap();
    assert_eq!(reply["answer"], "Ship it.");
    assert_eq!(reply["finish"], "end_turn");
    assert_eq!(reply["usage"]["input_tokens"], 12);
    assert_eq!(reply["usage"]["cached_input_tokens"], 900);

    let asked = ask(&f, &core, &fork_id, "ask-2", "And then?");
    until_commands(&f, 2).await;
    let taken = take(&f, &fork_id, 1).await;
    assert_eq!(
        taken["branch"],
        json!([{"question": "What is the plan?", "answer": "Ship it."}])
    );
    answer(
        &f,
        &fork_id,
        1,
        message("stop", json!([{"type": "text", "text": "Rest."}])),
    )
    .await;
    assert_eq!(asked.await.unwrap().unwrap()["answer"], "Rest.");
}

/// A tool call in the answer ends the fork with the text before the call.
#[tokio::test]
async fn a_tool_call_ends_the_fork_with_the_text_before_it() {
    let f = fixture();
    let (_, core) = head(&f, true).await;
    let fork_id = prepare(&f, &core).await.unwrap();
    let asked = ask(&f, &core, &fork_id, "ask-1", "Look it up");
    until_commands(&f, 1).await;
    take(&f, &fork_id, 1).await;
    answer(
        &f,
        &fork_id,
        1,
        message(
            "toolUse",
            json!([{"type": "text", "text": "Let me check."},
                {"type": "toolCall", "id": "call_1", "name": "read", "arguments": {}},
                {"type": "text", "text": "after"}]),
        ),
    )
    .await;
    let reply = asked.await.unwrap().unwrap();
    assert_eq!(reply["answer"], "Let me check.");
    assert_eq!(reply["finish"], "tool_call_refused");
    let ended = ask(&f, &core, &fork_id, "ask-2", "Again").await.unwrap();
    assert_eq!(ended.unwrap_err().code, errors::FORK_ENDED);
    assert_eq!(fork_commands(&f).len(), 1, "an ended fork writes nothing");
}

/// Once the module stopped waiting for an attempt, its take is refused and its answer
/// dropped; an answer for another attempt than the one waited for is dropped too, and
/// the ask takes the answer of its own attempt.
#[tokio::test]
async fn takes_and_answers_for_attempts_no_longer_waited_for_are_refused_or_dropped() {
    let f = fixture();
    let (_, core) = head(&f, true).await;
    let fork_id = prepare(&f, &core).await.unwrap();
    let asked = ask(&f, &core, &fork_id, "ask-1", "Q");
    until_commands(&f, 1).await;
    take(&f, &fork_id, 1).await;
    let stale = answer(
        &f,
        &fork_id,
        2,
        message("stop", json!([{"type": "text", "text": "stale"}])),
    )
    .await;
    assert_eq!(stale, json!({}));
    answer(
        &f,
        &fork_id,
        1,
        message("stop", json!([{"type": "text", "text": "fresh"}])),
    )
    .await;
    assert_eq!(asked.await.unwrap().unwrap()["answer"], "fresh");
    let late = take(&f, &fork_id, 1).await;
    assert_eq!(late["refused"]["code"], "fork_not_asking", "{late}");
    answer(
        &f,
        &fork_id,
        1,
        message("stop", json!([{"type": "text", "text": "late"}])),
    )
    .await;
    let replay = ask(&f, &core, &fork_id, "ask-1", "Q")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(replay["answer"], "fresh", "the stored answer stands");
}

/// An attempt whose answer doesn't come within the ask limit is stopped with the stop
/// command and answered `model_error`, as on OpenCode 2.
#[tokio::test]
async fn an_attempt_past_the_ask_limit_is_stopped() {
    let f = fixture();
    let (_, core) = head(&f, true).await;
    f.endpoint
        .host
        .fork_flights()
        .set_test_ask_limit(std::time::Duration::from_millis(300));
    let fork_id = prepare(&f, &core).await.unwrap();
    let reply = ask(&f, &core, &fork_id, "ask-1", "Q")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reply["finish"], "model_error");
    assert_eq!(reply["answer"], "");
    let messages: Vec<Value> = until_commands(&f, 2)
        .await
        .iter()
        .map(|command| command["message"].clone())
        .collect();
    assert_eq!(
        messages,
        [
            json!(format!("/thalamus-fork {fork_id} 1")),
            json!(format!("/thalamus-fork-stop {fork_id} 1"))
        ]
    );
}

/// A Pi whose extension didn't say at attach that it answers forks is never sent the fork
/// command: prepare and ask are refused `fork_unsupported`.
#[tokio::test]
async fn an_extension_without_forks_is_refused_and_sent_nothing() {
    let f = fixture();
    let (reference, core) = head(&f, false).await;
    let refused = prepare(&f, &core).await.unwrap_err();
    assert_eq!(refused.code, errors::FORK_UNSUPPORTED);
    let session = f.endpoint.runner.session(&reference).unwrap().unwrap();
    f.endpoint.host.set_answers_forks(&session.key, true);
    let fork_id = prepare(&f, &core).await.unwrap();
    // The head's Pi attached again, from an extension that doesn't answer forks.
    f.endpoint.host.set_answers_forks(&session.key, false);
    let refused = ask(&f, &core, &fork_id, "ask-1", "Q")
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(refused.code, errors::FORK_UNSUPPORTED);
    assert!(fork_commands(&f).is_empty());
}

/// Routing relays on the head's route for the fork's session: the account question is
/// answered from the fork's admission, the head's account frozen at prepare, never
/// routing's own pick. A hold on that account refuses the attempt before its request,
/// and the routing question is refused the same way. A fork session with no question in
/// flight is refused `account_selection_refused`.
#[tokio::test]
async fn routing_for_a_forks_session_answers_its_admission() {
    let f = fixture();
    let (reference, core) = head(&f, true).await;
    let fake = crate::routing::tests::Fake::new();
    *fake.capabilities.lock().unwrap() = Some(["account_head_turn".into()].into());
    f.endpoint
        .runner
        .set_routing(crate::routing::Relay::new(fake.clone()));
    let fork_id = prepare(&f, &core).await.unwrap();
    // The head's account as routing admitted it for the head's model.
    let store = store(&f);
    let mut fork: crate::runner::fork::ForkRecord = store
        .read(&reference, |tx| tx.fork(&fork_id))
        .unwrap()
        .unwrap();
    fork.account = Some(crate::runner::fork::FrozenAccount {
        account_id: "a".into(),
        credential_id: "c".into(),
        provider: "test".into(),
        model: "pi-model".into(),
        head_key: reference.clone(),
    });
    store
        .write(&reference, |tx| {
            tx.put_fork(&fork.fork_id, &fork.child, &fork)
        })
        .unwrap();
    let routing = |op: Value| {
        let mut body = op;
        body["fork_session"] = json!(fork.child);
        head_request(&f.endpoint, HEAD, shim_v4::PI_ROUTING, body)
    };
    let idle = routing(
        json!({"op": "account_for", "provider": "test", "model": "pi-model",
        "refusals": true}),
    )
    .await
    .unwrap();
    assert_eq!(
        idle["refused"]["code"], "account_selection_refused",
        "{idle}"
    );
    assert_eq!(idle["choice"], Value::Null);

    let asked = ask(&f, &core, &fork_id, "ask-1", "Q");
    until_commands(&f, 1).await;
    let account = routing(
        json!({"op": "account_for", "provider": "test", "model": "pi-model",
        "refusals": true}),
    )
    .await
    .unwrap();
    assert_eq!(
        account,
        json!({"choice": {"account_id": "a", "credential_id": "c"}})
    );
    let requested: Vec<Value> = fake
        .calls
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, method, _)| method == "route.account_for")
        .map(|(_, _, params)| params["requested_account"].clone())
        .collect();
    assert_eq!(
        requested,
        [json!({"account_id": "a", "credential_id": "c"})]
    );
    let taken = take(&f, &fork_id, 1).await;
    assert!(taken.get("refused").is_none(), "{taken}");
    answer(
        &f,
        &fork_id,
        1,
        message("stop", json!([{"type": "text", "text": "ok"}])),
    )
    .await;
    asked.await.unwrap().unwrap();

    *fake.answer.lock().unwrap() = Err(json!({"code": "account_hold"}));
    let asked = ask(&f, &core, &fork_id, "ask-2", "Q2");
    until_commands(&f, 2).await;
    let held = routing(
        json!({"op": "account_for", "provider": "test", "model": "pi-model",
        "refusals": true}),
    )
    .await
    .unwrap();
    assert_eq!(
        held["refused"],
        json!({"code": "account_limit_exhausted", "routing_code": "account_hold"}),
        "{held}"
    );
    // The refusal ends the attempt before any model request: the ask is refused with it.
    let refused = asked.await.unwrap().unwrap_err();
    assert_eq!(refused.code, errors::FORK_ACCOUNT_HELD);
}

/// The payer store's rows, as Astrocyte reads them, without the store's own sequence.
fn payer_rows(payer: &crate::payer::Payer) -> Vec<Value> {
    payer
        .store()
        .with_read(|conn| {
            let mut query = conn.prepare(
                "SELECT attempt_id, harness, session, request_kind, step_ref, recorded_at_ms,
                    provider, model, charge_basis, auth_selection, account_ref, outcome,
                    provider_request_id, provider_response_id, usage_json
                 FROM payer_record ORDER BY seq",
            )?;
            let rows = query
                .query_map([], |r| {
                    Ok(json!({
                        "attempt_id": r.get::<_, String>(0)?,
                        "harness": r.get::<_, String>(1)?,
                        "session": r.get::<_, String>(2)?,
                        "request_kind": r.get::<_, String>(3)?,
                        "step_ref": r.get::<_, Option<String>>(4)?,
                        "recorded_at_ms": r.get::<_, i64>(5)?,
                        "provider": r.get::<_, String>(6)?,
                        "model": r.get::<_, String>(7)?,
                        "charge_basis": r.get::<_, Option<String>>(8)?,
                        "auth_selection": r.get::<_, String>(9)?,
                        "account_ref": r.get::<_, Option<String>>(10)?,
                        "outcome": r.get::<_, Option<String>>(11)?,
                        "provider_request_id": r.get::<_, Option<String>>(12)?,
                        "provider_response_id": r.get::<_, Option<String>>(13)?,
                        "usage_json": r.get::<_, Option<String>>(14)?,
                    }))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .unwrap()
}

/// Waits until the payer store holds `count` rows, and answers them.
async fn until_rows(payer: &crate::payer::Payer, count: usize) -> Vec<Value> {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        let rows = payer_rows(payer);
        if rows.len() >= count {
            return rows;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "payer rows: {rows:?}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

/// Each answered fork request is billed by exactly one `fork_answer` row, under the
/// fork's own session, declared before it (harness `pi`, the head's owner), with the
/// head's login and charge basis from the head's own newest payer row and the answer's
/// usage. A billing report the auth plugin sends for the fork's session anyway is dropped,
/// never stored as a `main` row.
#[tokio::test]
async fn each_answered_fork_request_is_billed_once_under_the_forks_session() {
    let f = fixture();
    let (_, core) = head(&f, true).await;
    let dir = tempfile::tempdir().unwrap();
    let (db, high_water) =
        crate::payer::store::open(&crate::payer::store::path(dir.path())).unwrap();
    let payer = Arc::new(crate::payer::Payer::with(
        db,
        high_water,
        None,
        Box::new(|| 1_700_000_000_000),
        Default::default(),
    ));
    f.endpoint.runner.enable_payer(payer.clone()).unwrap();
    // The head's own last request, as its auth plugin billed it.
    payer
        .insert(&[Row {
            attempt_id: "head-attempt-1".into(),
            harness: "pi".into(),
            session: HEAD.into(),
            request_kind: "main".into(),
            step_ref: None,
            provider: "test".into(),
            model: "pi-model".into(),
            charge_basis: Some("subscription_included".into()),
            auth_selection: "cred-head".into(),
            account_ref: Some("acct-head".into()),
            outcome: Some("completed".into()),
            provider_request_id: None,
            provider_response_id: None,
            usage_json: None,
        }])
        .unwrap();
    let fork_id = prepare(&f, &core).await.unwrap();
    let fork: crate::runner::fork::ForkRecord = store(&f)
        .read(&reference(HEAD), |tx| tx.fork(&fork_id))
        .unwrap()
        .unwrap();
    assert!(
        payer.declared("pi", &fork.child),
        "the fork's session is declared before its first row"
    );
    let owner: Option<String> = payer
        .store()
        .with_read(|conn| {
            conn.query_row(
                "SELECT owner_principal FROM payer_session WHERE harness='pi' AND session=?1",
                [&fork.child],
                |r| r.get(0),
            )
        })
        .unwrap();
    assert_eq!(
        owner,
        payer.known(&reference(HEAD)).unwrap().owner,
        "the head's owner"
    );
    assert!(owner.is_some());

    let asked = ask(&f, &core, &fork_id, "ask-1", "Plain?");
    until_commands(&f, 1).await;
    take(&f, &fork_id, 1).await;
    answer(
        &f,
        &fork_id,
        1,
        message("stop", json!([{"type": "text", "text": "Plainly."}])),
    )
    .await;
    asked.await.unwrap().unwrap();
    let asked = ask(&f, &core, &fork_id, "ask-2", "Tool?");
    until_commands(&f, 2).await;
    take(&f, &fork_id, 1).await;
    answer(
        &f,
        &fork_id,
        1,
        message(
            "toolUse",
            json!([{"type": "text", "text": "Checking."},
                {"type": "toolCall", "id": "call_1", "name": "read", "arguments": {}}]),
        ),
    )
    .await;
    assert_eq!(asked.await.unwrap().unwrap()["finish"], "tool_call_refused");
    // The auth plugin's billing report for the fork's session is not stored.
    let report = head_request(
        &f.endpoint,
        HEAD,
        shim_v4::PI_ROUTING,
        json!({"op": "report", "sequence": 1, "fork_session": fork.child,
            "report": crate::payer::report::stand_in("fork-report-1", "primary", "completed")}),
    )
    .await
    .unwrap();
    assert_eq!(report, json!({"choice": null}));

    let rows = until_rows(&payer, 3).await;
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    let rows_now = payer_rows(&payer);
    assert_eq!(rows_now, rows, "no other row follows");
    let forks: Vec<&Value> = rows
        .iter()
        .filter(|row| row["session"] == fork.child.as_str())
        .collect();
    assert_eq!(forks.len(), 2, "{rows:?}");
    for row in &forks {
        assert_eq!(row["request_kind"], "fork_answer");
        assert_eq!(row["harness"], "pi");
        assert_eq!(row["auth_selection"], "cred-head");
        assert_eq!(row["account_ref"], "acct-head");
        assert_eq!(row["charge_basis"], "subscription_included");
        assert_eq!(row["outcome"], "completed");
        assert_eq!(
            serde_json::from_str::<Value>(row["usage_json"].as_str().unwrap()).unwrap(),
            json!({"usage_by_model": [{"model_used": "pi-model", "usage": {"input_tokens": 12,
                "cached_input_tokens": 900, "cache_write_tokens": 30, "output_tokens": 7}}]})
        );
    }
    assert_ne!(forks[0]["attempt_id"], forks[1]["attempt_id"]);
    // With THALAMUS_PI_FORK_PAYER_SAMPLES set, the two rows are written there as sample
    // rows for Astrocyte's reader of `fork_answer` rows to test against.
    if let Some(dir) = std::env::var_os("THALAMUS_PI_FORK_PAYER_SAMPLES") {
        let dir = std::path::PathBuf::from(dir);
        std::fs::create_dir_all(&dir).unwrap();
        for (name, row) in [
            ("fork-answer-plain.json", forks[0]),
            ("fork-answer-tool-call-refused.json", forks[1]),
        ] {
            let text = serde_json::to_string_pretty(row).unwrap();
            std::fs::write(dir.join(name), format!("{text}\n")).unwrap();
        }
    }
}
