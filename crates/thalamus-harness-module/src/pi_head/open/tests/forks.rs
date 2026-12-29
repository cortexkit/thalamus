//! Forks on a Pi head (`runner::fork::pi`), against the stand-in Pi: the module writes
//! the fork command to the head's Pi, and the test plays the extension's part, taking the
//! question and handing back the model's answer.
use super::*;
use crate::payer::report::Row;
use crate::runner::Refusal;
use crate::StoreAssembly;
use cortexkit_role_llm_runner::{errors, ops};

mod fork_effort;
#[path = "../../../runner/fork/pi/tools_tests.rs"]
mod tools_tests;

const HEAD: &str = "fork-head";
const CALLER: &str = "prefrontal-core";

/// A Pi head on a journal of its own, attached by an extension that answers forks when
/// `forks`, adopted by core, with one finished turn stored and `CALLER` among its fork
/// callers. Answers its reference and the caller's binding.
async fn head(f: &Fixture, forks: bool) -> (String, crate::runner::Binding) {
    head_with_provider(f, forks, "test").await
}

async fn head_with_provider(
    f: &Fixture,
    forks: bool,
    provider: &str,
) -> (String, crate::runner::Binding) {
    let file = f._dir.path().join(format!("{HEAD}.jsonl"));
    let header = json!({"type": "session", "version": 3, "id": HEAD,
        "timestamp": "2026-11-07T10:00:00.000Z", "cwd": crate::tests::absolute_path("/project")});
    std::fs::write(&file, format!("{header}\n")).unwrap();
    let mut body = payload(HEAD);
    body["model"]["provider"] = json!(provider);
    f.pi.state.lock().unwrap().model.0 = provider.into();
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
    let prepared = call_as(
        &f.endpoint.runner,
        core,
        ops::SESSION_FORK_PREPARE,
        json!({}),
    )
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
    tokio::spawn(async move { call_as(&runner, &core, ops::SESSION_FORK_ASK, params).await })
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
        callback(f, fork_id, attempt),
    )
    .await
    .unwrap()
}

fn run_from_command(command: &Value) -> &str {
    command["message"]
        .as_str()
        .unwrap()
        .split_whitespace()
        .nth(3)
        .unwrap()
}

fn callback(f: &Fixture, fork_id: &str, attempt: u64) -> Value {
    let mut body = json!({"fork_id": fork_id, "attempt": attempt});
    let prefix = format!("/thalamus-fork {fork_id} {attempt} ");
    if let Some(command) = fork_commands(f).into_iter().rfind(|cmd| {
        cmd["message"]
            .as_str()
            .is_some_and(|text| text.starts_with(&prefix))
    }) {
        body["run_id"] = json!(run_from_command(&command));
    }
    body
}

/// Pi's `AssistantMessage` for a fork's request.
fn message(stop: &str, content: Value) -> Value {
    json!({"role": "assistant", "content": content, "stopReason": stop, "api": "anthropic-messages",
        "provider": "test", "model": "pi-model", "responseId": "msg_fork_answer", "timestamp": 5,
        "usage": {"input": 12, "output": 7, "cacheRead": 900, "cacheWrite": 30, "totalTokens": 949,
            "cost": {"input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "total": 0}}})
}

/// A synthetic answer whose 30 cache-write tokens include 20 one-hour tokens.
fn message_with_cache_split(stop: &str, content: Value) -> Value {
    let mut answer = message(stop, content);
    answer["usage"]["cacheWrite1h"] = json!(20);
    answer
}

async fn answer(f: &Fixture, fork_id: &str, attempt: u64, message: Value) -> Value {
    let mut body = callback(f, fork_id, attempt);
    body["message"] = message;
    head_request(&f.endpoint, HEAD, shim_v4::PI_FORK_ANSWER, body)
        .await
        .unwrap()
}

#[tokio::test]
async fn a_fork_ask_ends_when_pis_stdout_closes_after_the_command_reply() {
    let f = fixture();
    let (_, core) = head(&f, true).await;
    let fork = prepare(&f, &core).await.unwrap();
    // Asked once, not through `ask`: that repeats a `transient` refusal twenty times, which
    // is this ask's expected answer, and the repeats would be timed as part of the ask.
    let runner = f.endpoint.runner.clone();
    let request = json!({"method": ops::SESSION_FORK_ASK,
        "params": {"fork_id": fork, "ask_id": "ask", "question": "What is the plan?"}});
    let waiting =
        tokio::spawn(async move { runner.dispatch(&core, request.to_string().as_bytes()).await });
    until_commands(&f, 1).await;
    // The stand-in answers commands in order. This response proves the fork command's
    // response has already arrived, so EOF cannot be reported by the command call.
    f.pi.rpc.get_state().await.unwrap();
    assert_eq!(take(&f, &fork, 1).await["question"], "What is the plan?");
    f.pi.rpc.end_calls_for_test();

    // Without the end of stdout the ask would wait for minutes, so this limit can be generous
    // to a busy build machine.
    let refusal = tokio::time::timeout(std::time::Duration::from_secs(20), waiting)
        .await
        .expect("the fork ask should finish after Pi stdout closes")
        .unwrap()
        .unwrap_err();
    assert_eq!(refusal.code, errors::TRANSIENT, "{refusal:?}");
    assert_eq!(refusal.message, "the head's Pi is unavailable");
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
    let run_id = run_from_command(&commands[0]);
    assert!(run_id.starts_with("fork_run_"));
    assert_eq!(
        commands[0],
        json!({"type": "prompt", "message": format!("/thalamus-fork {fork_id} 1 {run_id}"),
            "id": commands[0]["id"]}),
        "the command carries no streamingBehavior"
    );
    let taken = take(&f, &fork_id, 1).await;
    assert_eq!(taken["fork_id"], fork_id.as_str(), "{taken}");
    assert_eq!(taken["attempt"], 1);
    assert_eq!(taken["run_id"], run_id);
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
    call_as(
        &f.endpoint.runner,
        &core,
        ops::SESSION_FORK_END,
        json!({"fork_id": fork_id}),
    )
    .await
    .unwrap();
    assert_eq!(
        ask(&f, &core, &fork_id, "ask-3", "Again?")
            .await
            .unwrap()
            .unwrap_err()
            .code,
        errors::FORK_ENDED
    );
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
    let commands = until_commands(&f, 2).await;
    let run_id = run_from_command(&commands[0]);
    let messages: Vec<Value> = commands
        .iter()
        .map(|command| command["message"].clone())
        .collect();
    assert_eq!(
        messages,
        [
            json!(format!("/thalamus-fork {fork_id} 1 {run_id}")),
            json!(format!("/thalamus-fork-stop {fork_id} 1 {run_id}"))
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
        account["choice"],
        json!({"account_id": "a", "credential_id": "c"})
    );
    assert!(account["ask"].is_string(), "{account}");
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

#[tokio::test]
async fn routing_unused_returns_the_admission_only_to_its_fork_run() {
    let f = fixture();
    let (core, fork_id, fake) = fork_with_routed_parent(&f).await;
    let reference = reference(HEAD);
    let fork: crate::runner::fork::ForkRecord = store(&f)
        .read(&reference, |tx| tx.fork(&fork_id))
        .unwrap()
        .unwrap();
    let pending = ask(&f, &core, &fork_id, "ask-1", "Q");
    let commands = until_commands(&f, 1).await;
    let run = run_from_command(&commands[0]);
    let routing = |value| head_request(&f.endpoint, HEAD, shim_v4::PI_ROUTING, value);
    let choice = routing(
        json!({"op":"account_for", "provider":"test", "model":"pi-model",
        "fork_session":fork.child, "run_id":run}),
    )
    .await
    .unwrap();
    let id = fake
        .calls
        .lock()
        .unwrap()
        .iter()
        .rev()
        .find(|(_, method, _)| method == "route.account_for")
        .unwrap()
        .2["admission_id"]
        .clone();
    let notice =
        |run_id: &str| json!({"op":"unused", "ask":id, "fork_session":fork.child, "run_id":run_id});
    assert_eq!(routing(notice("another-run")).await.unwrap(), json!({}));
    assert_eq!(choice["ask"], id);
    assert_eq!(routing(notice(run)).await.unwrap(), json!({}));
    assert_eq!(routing(notice(run)).await.unwrap(), json!({}));
    let observed = fake.observations(3).await;
    assert_eq!(observed[2]["kind"], "run_finished");
    assert_eq!(observed[2]["terminal_reason"], "not_sent");
    assert_eq!(observed[2]["admission_id"], id);
    assert_eq!(observed[2]["run_id"], run);
    let no_longer_held = routing(
        json!({"op":"account_for", "provider":"test", "model":"pi-model",
        "fork_session":fork.child, "run_id":run}),
    )
    .await
    .unwrap();
    assert_eq!(no_longer_held, json!({"choice":null}));
    answer(&f, &fork_id, 1, message("stop", json!([]))).await;
    pending.await.unwrap().unwrap();
    assert_eq!(fake.observations(3).await, observed);
}

async fn fork_with_routed_parent(
    f: &Fixture,
) -> (
    crate::runner::Binding,
    String,
    std::sync::Arc<crate::routing::tests::Fake>,
) {
    let (reference, core) = head(f, true).await;
    let fork_id = prepare(f, &core).await.unwrap();
    let fake = crate::routing::tests::Fake::new();
    *fake.capabilities.lock().unwrap() =
        Some(["account_fork_of".into(), "account_head_turn".into()].into());
    let relay = crate::routing::Relay::new(fake.clone());
    for id in ["head-admission-old", "head-admission-newest"] {
        relay
            .select_with_hint_until(
                &reference,
                "head-run",
                "test",
                "pi-model",
                None,
                None,
                None,
                None,
                Some(id.into()),
                true,
                None,
                tokio::time::Instant::now() + std::time::Duration::from_secs(5),
                || 100,
            )
            .await;
    }
    f.endpoint.runner.set_routing(relay);
    let store = store(f);
    let mut fork: crate::runner::fork::ForkRecord = store
        .read(&reference, |tx| tx.fork(&fork_id))
        .unwrap()
        .unwrap();
    fork.account = Some(crate::runner::fork::FrozenAccount {
        account_id: "a".into(),
        credential_id: "c".into(),
        provider: "test".into(),
        model: "pi-model".into(),
        head_key: reference,
    });
    store
        .write(&fork.session_ref, |tx| {
            tx.put_fork(&fork_id, &fork.child, &fork)
        })
        .unwrap();
    (core, fork_id, fake)
}

#[tokio::test]
async fn pi_model_fork_routes_with_the_fleet_name_and_replays_the_native_model() {
    let f = fixture();
    let (reference, core) = head_with_provider(&f, true, "openai-codex").await;
    let routing = crate::routing::tests::Fake::new();
    *routing.capabilities.lock().unwrap() =
        Some(["account_fork_of".into(), "account_head_turn".into()].into());
    let relay = crate::routing::Relay::new(routing.clone());
    relay
        .select_with_hint_until(
            &reference,
            "head-run",
            "openai",
            "pi-model",
            None,
            None,
            None,
            None,
            Some("head-admission".into()),
            true,
            None,
            tokio::time::Instant::now() + std::time::Duration::from_secs(5),
            || 100,
        )
        .await;
    f.endpoint.runner.set_routing(relay);
    let fork = prepare(&f, &core).await.unwrap();
    let asked = ask(&f, &core, &fork, "ask-1", "Q");
    until_commands(&f, 1).await;
    let native = take(&f, &fork, 1).await;
    assert_eq!(
        native["model"],
        json!({"provider":"openai-codex", "id":"pi-model"})
    );
    let accounts = routing.account_requests();
    let fork_account = accounts.last().unwrap();
    assert_eq!(fork_account["provider"], "openai");
    assert_eq!(fork_account["model"], "pi-model");
    assert_eq!(
        fork_account["fork_of"],
        json!({"admission_id": "head-admission"})
    );
    answer(&f, &fork, 1, message("stop", json!([]))).await;
    asked.await.unwrap().unwrap();
}

#[tokio::test]
async fn declared_fork_of_asks_under_the_heads_newest_admission() {
    let f = fixture();
    let (core, fork_id, fake) = fork_with_routed_parent(&f).await;
    let asked = ask(&f, &core, &fork_id, "ask-1", "Q");
    until_commands(&f, 1).await;
    let taken = take(&f, &fork_id, 1).await;
    assert!(taken.get("refused").is_none(), "{taken}");
    let params = fake
        .calls
        .lock()
        .unwrap()
        .iter()
        .rev()
        .find(|(_, method, _)| method == "route.account_for")
        .unwrap()
        .2
        .clone();
    assert_eq!(
        params["fork_of"],
        json!({"admission_id": "head-admission-newest"})
    );
    assert_eq!(params["head_turn"], true);
    assert_eq!(params["provider"], "test");
    assert_eq!(params["model"], "pi-model");
    assert_ne!(params["admission_id"], "head-admission-newest");
    assert_ne!(
        params["conversation_key"],
        params["fork_of"]["admission_id"]
    );
    for field in [
        "requested_account",
        "warm_credential",
        "parent_conversation_key",
        "candidates",
    ] {
        assert!(params.get(field).is_none(), "{field}");
    }
    answer(
        &f,
        &fork_id,
        1,
        message("stop", json!([{"type": "text", "text": "ok"}])),
    )
    .await;
    assert_eq!(asked.await.unwrap().unwrap()["answer"], "ok");
}

#[tokio::test]
async fn fork_of_retries_only_the_contract_hold_codes() {
    for error in [
        json!({"code": "account_hold", "detail": {
            "reason": "fork_parent_account_unavailable", "until_ms": 900100
        }}),
        json!({"code": "account_hold", "detail": {"reason": "other_hold", "until_ms": 700100}}),
        json!({"code": "account_pool_exhausted"}),
        json!({"code": "account_hold", "detail": {"retry_after_s": 40}}),
        json!({"code": "account_pool_exhausted", "detail": {"reset_at_ms": u64::MAX}}),
        json!({"code": "account_pool_exhausted", "detail": {"reset_at_ms": 600100, "retry_after_s": 180}}),
        json!({"code": "account_selection_unavailable"}),
        json!({"code": "invalid_request", "detail": {"field": "fork_of"}}),
        json!({"code": "expired_parent"}),
        json!({"code": "account_selection_disabled"}),
    ] {
        let f = fixture();
        let (core, fork_id, fake) = fork_with_routed_parent(&f).await;
        *fake.answer.lock().unwrap() = Err(error.clone());
        let before = crate::now().0;
        let asked = ask(&f, &core, &fork_id, "ask-1", "Q");
        until_commands(&f, 1).await;
        let taken = take(&f, &fork_id, 1).await;
        assert!(taken.get("refused").is_some(), "{taken}");
        let refused = asked.await.unwrap().unwrap_err();
        let retry = matches!(
            error["code"].as_str(),
            Some("account_hold" | "account_pool_exhausted" | "account_selection_unavailable")
        );
        assert_eq!(
            refused.code,
            if retry {
                errors::FORK_ACCOUNT_HELD
            } else {
                errors::FORK_ACCOUNT_BLOCKED
            },
            "{refused:?}"
        );
        let detail = refused.detail.unwrap();
        assert_eq!(detail["routing_code"], error["code"]);
        if retry {
            for (key, value) in error["detail"].as_object().into_iter().flatten() {
                if key == "retry_after_s" && error["detail"]["reset_at_ms"].is_u64() {
                    continue; // The runner replaces a conflicting delay with the recheck delay below.
                }
                assert_eq!(&detail[key], value, "{key}");
            }
            // Routing's time names a recheck, not the provider's reset.
            let wait = match &error["detail"] {
                named if named.get("until_ms").is_some() => Some(0),
                named if named["reset_at_ms"].is_u64() => {
                    let at = named["reset_at_ms"].as_u64().unwrap();
                    let remaining = |now| at.saturating_sub(now).div_ceil(1000);
                    let seconds = detail["retry_after_s"].as_u64().unwrap();
                    assert!((remaining(crate::now().0)..=remaining(before)).contains(&seconds));
                    Some(seconds)
                }
                named => named["retry_after_s"].as_u64(),
            };
            assert_eq!(detail["retry_after_s"].as_u64(), wait, "{error}");
            let seconds = wait.map(|seconds| seconds as f64);
            assert_eq!(detail["retry_after_secs"].as_f64(), seconds, "{error}");
        } else {
            assert_eq!(detail, json!({"routing_code": error["code"]}));
        }
    }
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
            paid_credits: false,
            auth_selection: "cred-head".into(),
            sign_in: None,
            account_ref: Some("acct-head".into()),
            outcome: Some("completed".into()),
            provider_request_id: None,
            provider_response_id: None,
            usage_json: None,
            admission_id: None,
            run_id: None,
            turn_id: None,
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
        message_with_cache_split("stop", json!([{"type": "text", "text": "Plainly."}])),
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
        message_with_cache_split(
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
            json!({"usage_by_model": [{"model_used": "pi-model",
                "cache_write_5m_tokens": 10, "cache_write_1h_tokens": 20,
                "usage": {"input_tokens": 12,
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

/// A real Pi head (the pinned Pi, `PI_BIN`) on `probe-think`, a model that thinks, adopted by
/// core, with `CALLER` among its fork callers. Plan tool `bash` prints `PROBE_TOOL`.
async fn real_head(f: &Fixture) -> (RealPi, crate::runner::Binding) {
    f.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content":[{"type":"text","text":"PROBE_TOOL"}]}),
    );
    let pi = start_real_pi_on(f, &[], None, ("probe", "probe-think")).await;
    let core = head_binding(&pi.session, CALLER);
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
    store(f)
        .write(&core.session_ref().unwrap(), |tx| {
            tx.put_fork_callers(&[CALLER.to_owned()])
        })
        .unwrap();
    (pi, core)
}

/// Ask `question` on a real Pi head's fork and wait, at most a minute, for the answer.
async fn real_ask(
    f: &Fixture,
    core: &crate::runner::Binding,
    fork_id: &str,
    ask_id: &str,
    question: &str,
) -> Result<Value, Refusal> {
    tokio::time::timeout(
        std::time::Duration::from_secs(60),
        ask(f, core, fork_id, ask_id, question),
    )
    .await
    .expect("the fork's question was answered within a minute")
    .unwrap()
}

/// The newest model request the stand-in model captured whose last message holds
/// `marker`.
fn request_ending_with(port: u16, marker: &str) -> Option<Value> {
    captures(port).into_iter().rfind(|request| {
        request["body"]["messages"]
            .as_array()
            .and_then(|messages| messages.last())
            .is_some_and(|last| last.to_string().contains(marker))
    })
}

/// Where `fork`'s text first differs from `head`'s, if it does: the byte offset and a
/// stretch of each around it.
fn byte_difference(label: &str, head: &Value, fork: Option<&Value>) -> Option<String> {
    let head = head.to_string();
    let fork = fork.map(Value::to_string).unwrap_or_default();
    if head == fork {
        return None;
    }
    let at = head
        .bytes()
        .zip(fork.bytes())
        .position(|(a, b)| a != b)
        .unwrap_or(head.len().min(fork.len()));
    let around = |text: &str| {
        let bytes = text.as_bytes();
        String::from_utf8_lossy(
            &bytes[at.saturating_sub(40).min(bytes.len())..(at + 80).min(bytes.len())],
        )
        .into_owned()
    };
    Some(format!(
        "{label}: first differing byte at {at}: head …{}… fork …{}…",
        around(&head),
        around(&fork)
    ))
}

/// Every place the fork's request `fork` departs from the head's request as of the
/// fork's preparation (`base`), then the head's finished answer to it as the head's own
/// next request (`after`) carries it, then the question: each top-level member but the
/// messages, each base message, the answer, and the count.
fn fork_differences(base: &Value, fork: &Value, after: &Value) -> Vec<String> {
    let (base, fork, after) = (&base["body"], &fork["body"], &after["body"]);
    let mut found = Vec::new();
    let members: std::collections::BTreeSet<&String> = base
        .as_object()
        .into_iter()
        .chain(fork.as_object())
        .flat_map(|object| object.keys())
        .collect();
    for member in members.into_iter().filter(|member| *member != "messages") {
        if let Some(difference) = byte_difference(
            &format!("member `{member}`"),
            base.get(member).unwrap_or(&Value::Null),
            Some(fork.get(member).unwrap_or(&Value::Null)),
        ) {
            found.push(difference);
        }
    }
    let empty = Vec::new();
    let based = base["messages"].as_array().unwrap_or(&empty);
    let forked = fork["messages"].as_array().unwrap_or(&empty);
    for (at, message) in based.iter().enumerate() {
        found.extend(byte_difference(
            &format!("messages[{at}]"),
            message,
            forked.get(at),
        ));
    }
    match after["messages"].get(based.len()) {
        Some(answer) => found.extend(byte_difference(
            &format!("messages[{}] (the head's finished answer)", based.len()),
            answer,
            forked.get(based.len()),
        )),
        None => found.push("the head's next request carries no answer to compare".into()),
    }
    if forked.len() != based.len() + 2 {
        found.push(format!(
            "the fork's request has {} messages, the base {} (expected the base, the answer and the question)",
            forked.len(),
            based.len()
        ));
    }
    found
}

/// Design proof 1 and 2, on real Pi 1.5.0 against the stand-in model: the head runs a
/// tool turn and a plain turn; a fork is prepared; the head changes its thinking level and
/// runs another turn; the fork's question goes out as the head's request as of the
/// preparation, then the head's finished answer, then the question, member for member and
/// message for message, and nothing is written to the head's journal. A second question
/// carries the first question and its answer as the branch.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN) and python3"]
async fn real_pi_fork_extends_the_heads_request_as_of_its_preparation() {
    let f = fixture();
    let (mut pi, core) = real_head(&f).await;
    let runner = f.endpoint.runner.clone();
    let port = pi.port;
    core_turn(&runner, &core, &mut pi, "tool", "TOOL_TURN first").await;
    core_turn(&runner, &core, &mut pi, "plain", "PLAIN_TURN").await;
    let base = request_ending_with(port, "PLAIN_TURN").expect("the plain turn's request");
    let fork_id = prepare(&f, &core).await.unwrap();
    pi.rpc.set_thinking_level("high").await.unwrap();
    core_turn(&runner, &core, &mut pi, "after", "AFTER_TURN").await;
    let after = request_ending_with(port, "AFTER_TURN").expect("the later turn's request");
    let journal = session_file(pi.root.path());
    let written = std::fs::read_to_string(&journal).unwrap();

    let reply = real_ask(&f, &core, &fork_id, "q1", "FORK_QUESTION_ONE")
        .await
        .unwrap();
    assert_eq!(reply["finish"], "end_turn", "{reply}");
    assert_eq!(reply["answer"], "PROBE_DONE", "{reply}");
    let fork = request_ending_with(port, "FORK_QUESTION_ONE").expect("the fork's request");
    let differences = fork_differences(&base, &fork, &after);
    for difference in &differences {
        eprintln!("pi fork proof: {difference}");
    }
    // Checked last, so the branch below is proven or disproven whatever this finds.
    assert_eq!(
        std::fs::read_to_string(&journal).unwrap(),
        written,
        "the fork wrote to the head's journal"
    );

    let reply = real_ask(&f, &core, &fork_id, "q2", "FORK_QUESTION_TWO")
        .await
        .unwrap();
    assert_eq!(reply["finish"], "end_turn", "{reply}");
    let second =
        request_ending_with(port, "FORK_QUESTION_TWO").expect("the second question's request");
    let first = fork["body"]["messages"].as_array().unwrap();
    let carried = second["body"]["messages"].as_array().unwrap();
    assert_eq!(carried.len(), first.len() + 2, "{second}");
    for (at, message) in first.iter().enumerate() {
        assert_eq!(
            byte_difference(&format!("messages[{at}]"), message, carried.get(at)),
            None
        );
    }
    assert_eq!(carried[first.len()]["role"], "assistant", "{second}");
    assert!(
        carried[first.len()].to_string().contains("PROBE_DONE"),
        "{second}"
    );
    assert!(
        differences.is_empty(),
        "the fork's request departs from the head's: {differences:#?}"
    );
    assert_eq!(
        std::fs::read_to_string(&journal).unwrap(),
        written,
        "the fork wrote to the head's journal"
    );
}

/// Design proof 3: a model answer with a tool call ends the fork with the text before
/// the call (none here), and no tool runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN) and python3"]
async fn real_pi_fork_tool_call_ends_the_fork() {
    let f = fixture();
    let (mut pi, core) = real_head(&f).await;
    let runner = f.endpoint.runner.clone();
    core_turn(&runner, &core, &mut pi, "plain", "PLAIN_TURN").await;
    let fork_id = prepare(&f, &core).await.unwrap();
    // The head's finished turn can still be probing catalogs while the fork answers.
    // Count tool dispatches, not those background reads.
    let tool_calls = || {
        f.provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, body)| body["tool_call_id"].is_string())
            .count()
    };
    let tools = tool_calls();
    let reply = real_ask(&f, &core, &fork_id, "q1", "TOOL_TURN from the fork")
        .await
        .unwrap();
    assert_eq!(reply["finish"], "tool_call_refused", "{reply}");
    assert_eq!(reply["answer"], "", "{reply}");
    assert_eq!(tool_calls(), tools, "the fork dispatched a tool");
    let ended = real_ask(&f, &core, &fork_id, "q2", "Again").await;
    assert_eq!(ended.unwrap_err().code, errors::FORK_ENDED);
}

/// Design proof 4: a Pi restarted after the fork's preparation keeps none of the head's
/// requests. The base of a fork that nobody asked yet is then built from the head's stored
/// messages, so the question still goes out after the whole conversation.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN) and python3"]
async fn real_pi_fork_after_a_pi_restart_is_asked_after_the_stored_messages() {
    let f = fixture();
    let (mut pi, core) = real_head(&f).await;
    let runner = f.endpoint.runner.clone();
    core_turn(&runner, &core, &mut pi, "plain", "PLAIN_TURN").await;
    // The fork's base is the head's newest stored message, which has to be the turn's answer.
    let stored = async {
        loop {
            runner.sweep().await;
            let page = json!({"limit": 1});
            let page = call_as(&runner, &core, "session.read", page).await.unwrap();
            if page["messages"][0].to_string().contains("PROBE_DONE") {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    };
    tokio::time::timeout(std::time::Duration::from_secs(30), stored)
        .await
        .expect("the turn's answer was never stored");
    let fork_id = prepare(&f, &core).await.unwrap();
    let original = session_file(pi.root.path());
    pi.stop().await;
    let again = start_real_pi_on(
        &f,
        &["--session".into(), original.into()],
        None,
        ("probe", "probe-think"),
    )
    .await;
    assert_eq!(again.session, pi.session, "the same head attached again");
    // The module knew the session already, so the rig's wait for an attach passed at once:
    // wait for the new Pi's own attach to bind its pipe to the head.
    let key = runner
        .session(&core.session_ref().unwrap())
        .unwrap()
        .unwrap()
        .key;
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
    while !matches!(f.endpoint.host.fork_link(&key),
        Some((Some(rpc), true)) if Arc::ptr_eq(&rpc, &again.rpc))
    {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the restarted Pi never attached"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    let reply = real_ask(&f, &core, &fork_id, "q1", "FORK_AFTER_RESTART")
        .await
        .unwrap();
    assert_eq!(reply["answer"], "PROBE_DONE", "{reply}");
    let asked = request_ending_with(again.port, "FORK_AFTER_RESTART").expect("the fork's request");
    let messages = asked["body"]["messages"].as_array().unwrap();
    let [.., prompt, answer, _] = messages.as_slice() else {
        panic!("{asked}");
    };
    assert!(prompt.to_string().contains("PLAIN_TURN"), "{asked}");
    assert_eq!(answer["role"], "assistant", "{asked}");
    assert!(answer.to_string().contains("PROBE_DONE"), "{asked}");
}

/// Design proof 5: a routing hold on the head's account refuses the question before the
/// extension makes any request.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN) and python3"]
async fn real_pi_fork_held_account_refuses_the_question() {
    let f = fixture();
    let (mut pi, core) = real_head(&f).await;
    let runner = f.endpoint.runner.clone();
    let reference = core.session_ref().unwrap();
    core_turn(&runner, &core, &mut pi, "plain", "PLAIN_TURN").await;
    let fake = crate::routing::tests::Fake::new();
    *fake.capabilities.lock().unwrap() = Some(["account_head_turn".into()].into());
    runner.set_routing(crate::routing::Relay::new(fake.clone()));
    let fork_id = prepare(&f, &core).await.unwrap();
    // The head's account as routing admitted it for the head's model; this rig's Pi has no
    // auth plugin to ask routing for it.
    let store = store(&f);
    let mut fork: crate::runner::fork::ForkRecord = store
        .read(&reference, |tx| tx.fork(&fork_id))
        .unwrap()
        .unwrap();
    fork.account = Some(crate::runner::fork::FrozenAccount {
        account_id: "a".into(),
        credential_id: "c".into(),
        provider: "probe".into(),
        model: "probe-think".into(),
        head_key: reference.clone(),
    });
    store
        .write(&reference, |tx| {
            tx.put_fork(&fork.fork_id, &fork.child, &fork)
        })
        .unwrap();
    *fake.answer.lock().unwrap() = Err(json!({"code": "account_hold"}));
    let sent = captures(pi.port).len();
    let refused = real_ask(&f, &core, &fork_id, "q1", "FORK_ON_HOLD")
        .await
        .unwrap_err();
    assert_eq!(refused.code, errors::FORK_ACCOUNT_HELD, "{refused:?}");
    // The extension stops once the module refuses to hand it the question; wait briefly
    // so a model request, had one been sent, would show.
    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    assert_eq!(captures(pi.port).len(), sent, "nothing was sent");
}
