use super::*;
use crate::native_tools::{OpenedRoute, Outcome, Provider, Route};
use std::time::Duration;

const READ_RESULT: &str = "FORK_READ_RESULT";
const REFUSAL: &str = "This tool isn't available on a quick question.";

struct ReadOnlyProvider(fakes::ProviderHandle);
struct ReadOnlyRoute(Arc<dyn Route>);

#[async_trait]
impl Provider for ReadOnlyProvider {
    async fn modules(&self) -> Result<Vec<String>, Outcome> {
        self.0.modules().await
    }

    async fn open(
        &self,
        module: &str,
        bind: Option<&subc_protocol::BindIdentity>,
        scope: Option<&crate::management::SessionScope>,
    ) -> Result<OpenedRoute, Outcome> {
        let mut opened = self.0.open(module, bind, scope).await?;
        if module == "aft" {
            opened.route = Arc::new(ReadOnlyRoute(opened.route));
        }
        Ok(opened)
    }
}

#[async_trait]
impl Route for ReadOnlyRoute {
    async fn request(&self, body: Value, timeout: Duration) -> Result<Value, Outcome> {
        let catalog = body["name"] == "tool.catalog";
        let mut result = self.0.request(body, timeout).await?;
        if catalog {
            if let Some(tools) = result["tools"].as_array_mut() {
                for tool in tools.iter_mut().filter(|tool| tool["name"] == "read") {
                    tool["read_only"] = json!(true);
                }
            }
        }
        Ok(result)
    }

    async fn close(&self) {
        self.0.close().await;
    }
}

fn tools_fixture() -> Fixture {
    let config: crate::config::PiConfig = crate::config::PiConfig::default();
    let f = fixture_with(|provider| Arc::new(ReadOnlyProvider(provider)));
    f.endpoint.runner.set_fork_tools_on("pi", config.fork_tools);
    f.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "read".into()),
        json!({"content":[{"type":"text","text": READ_RESULT}]}),
    );
    f
}

fn tool_question(fork_id: &str, ask_id: &str, question: &str) -> Value {
    json!({"fork_id":fork_id, "ask_id":ask_id, "question":question, "allowed_tools":["read"]})
}

fn start_tool_ask(
    f: &Fixture,
    core: &crate::runner::Binding,
    body: Value,
) -> tokio::task::JoinHandle<Result<Value, Refusal>> {
    let runner = f.endpoint.runner.clone();
    let core = core.clone();
    tokio::spawn(async move { call_as(&runner, &core, ops::SESSION_FORK_ASK, body).await })
}

async fn tool_ask(f: &Fixture, core: &crate::runner::Binding, body: Value) -> Value {
    tokio::time::timeout(Duration::from_secs(35), start_tool_ask(f, core, body))
        .await
        .expect("fork ask did not finish")
        .unwrap()
        .unwrap()
}

async fn extension(f: &Fixture, path: &'static str, body: Value) -> Value {
    head_request(&f.endpoint, HEAD, path, body).await.unwrap()
}

#[tokio::test]
async fn stopped_fork_pi_reports_during_wind_down_without_admitting_work() {
    use crate::runner::fork::{AskRecord, ForkRecord};
    for (completed, reply_began) in [(0, true), (1, true), (0, false)] {
        let f = tools_fixture();
        let (_, core) = head(&f, true).await;
        let fork_id = prepare(&f, &core).await.unwrap();
        let runner = &f.endpoint.runner;
        let reference = core.session_ref().unwrap();
        let fork: ForkRecord = store(&f)
            .read(&reference, |tx| tx.fork(&fork_id))
            .unwrap()
            .unwrap();
        let payer = crate::payer::Payer::open(f._dir.path(), None).unwrap();
        runner.enable_payer(payer.clone()).unwrap();
        let mut head_row = crate::runner::fork::pi::payer_row(
            &fork,
            "paid-head",
            &message("stop", json!([])),
            "anthropic",
            "stand-in",
            None,
            crate::payer::store::Billed {
                auth_selection: "paid-key".into(),
                account_ref: None,
                charge_basis: None,
            },
        );
        head_row.session.clone_from(&fork.head);
        payer.insert(&[head_row]).unwrap();

        let pending = start_tool_ask(&f, &core, tool_question(&fork_id, "cut", "Q"));
        let commands = until_commands(&f, 1).await;
        let run_id = run_from_command(&commands[0]);
        let taken = take(&f, &fork_id, 1).await;
        assert_eq!(taken["fork_tools"], true);
        let mut report = json!({"fork_id":fork_id,"attempt":1,"run_id":run_id,"step":1,
            "name":"read","tool_call_id":"call_cut","arguments":{}});
        assert_eq!(
            extension(&f, shim_v4::PI_FORK_STEP, report.clone()).await["step"],
            1
        );
        if completed == 1 {
            report["message"] = message("toolUse", json!([{"type":"text","text":"First."}]));
            assert_eq!(
                extension(&f, shim_v4::PI_FORK_REPORT, report.clone()).await["accepted"],
                true
            );
            report["step"] = json!(2);
            assert_eq!(
                extension(&f, shim_v4::PI_FORK_STEP, report.clone()).await["step"],
                2
            );
        }
        store(&f)
            .write(&reference, |tx| {
                let mut ask: AskRecord = tx.fork_ask(&fork_id, "cut")?.unwrap();
                ask.flight.as_mut().unwrap().budget_hold = Some(crate::routing::PlacedHold {
                    hold_id: "cut-hold".into(),
                    expires_at_ms: u64::MAX,
                    admission_id: "cut-admission".into(),
                    owner: None,
                    first_step: None,
                });
                tx.put_fork_ask(&fork_id, "cut", &ask)
            })
            .unwrap();

        assert!(runner.fork_tool_cancel("pi", &fork_id, run_id));
        until_commands(&f, 2).await;
        tokio::time::timeout(
            Duration::from_secs(1),
            call_as(
                runner,
                &core,
                ops::SESSION_FORK_END,
                json!({"fork_id":fork_id}),
            ),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(
            !pending.is_finished(),
            "fork_end must not wait for or drop the host's final report"
        );
        assert!(extension(&f, shim_v4::PI_FORK_STEP, report.clone())
            .await
            .get("step")
            .is_none());
        assert_eq!(
            extension(&f, shim_v4::PI_FORK_TOOL, report.clone()).await["outcome"],
            "cancelled"
        );
        assert!(dispatched(&f).is_empty());
        report["message"] = if reply_began {
            message("aborted", json!([{"type":"text","text":"abcdefgh"}]))
        } else {
            message("aborted", json!([]))
        };
        report["message"]["model"] = json!("stand-in");
        report["message"]["usage"] = if reply_began {
            json!({"input":12,"output":0,"cacheRead":0,"cacheWrite":0})
        } else {
            json!({"input":0,"output":0,"cacheRead":0,"cacheWrite":0})
        };
        assert_eq!(
            extension(&f, shim_v4::PI_FORK_REPORT, report.clone()).await["accepted"],
            true
        );
        assert_eq!(
            extension(&f, shim_v4::PI_FORK_REPORT, report.clone()).await["accepted"],
            false
        );
        extension(&f, shim_v4::PI_FORK_ANSWER, report.clone()).await;
        let reply = tokio::time::timeout(Duration::from_secs(2), pending)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(reply["finish"], "model_error");
        assert_eq!(reply["usage"]["steps"], completed + 1);
        if reply_began {
            assert_eq!(reply["usage"]["input_tokens"], 12 * (completed + 1));
            assert!(store(&f).next_budget_release().unwrap().is_none());
        }
        assert_eq!(
            extension(&f, shim_v4::PI_FORK_REPORT, report).await["accepted"],
            false
        );
        store(&f).payer_drain(&payer).unwrap();
        let bills = payer.store().with_read(|db| {
            db.prepare("SELECT outcome, admission_id, usage_json FROM payer_record WHERE session=?1 ORDER BY seq")?
                .query_map([&fork.child], |row| Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?, row.get::<_, String>(2)?)))?.collect::<rusqlite::Result<Vec<_>>>()
        }).unwrap();
        assert_eq!(bills.len(), (completed + 1) as usize);
        if completed == 1 {
            assert_eq!(bills[0].0, "completed");
        }
        let (outcome, admission, usage) = bills.last().unwrap();
        assert_eq!(outcome, "cut");
        assert_eq!(admission.as_deref(), Some("cut-admission"));
        let usage: Value = serde_json::from_str(usage).unwrap();
        if reply_began {
            assert_eq!(usage["usage"]["input_tokens"], 12);
            assert_eq!(usage["usage"]["output_tokens"], 2);
            assert_eq!(usage["estimated"], json!(["output_tokens"]));
        } else {
            assert_eq!(usage, json!({"usage":{}}));
        }
    }
}

#[tokio::test]
async fn a_tool_free_pi_flight_accepts_an_older_extensions_callbacks_without_run_id() {
    let f = fixture();
    let (_, core) = head(&f, true).await;
    let fork_id = prepare(&f, &core).await.unwrap();
    let description = call_as(&f.endpoint.runner, &core, ops::ROLE_DESCRIBE, json!({}))
        .await
        .unwrap();
    assert!(description.get("fork_tools").is_none());
    let error = start_tool_ask(&f, &core, tool_question(&fork_id, "off", "won't send"))
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(error.code, "invalid_params");
    assert!(fork_commands(&f).is_empty());

    let pending = ask(&f, &core, &fork_id, "legacy", "Q");
    until_commands(&f, 1).await;
    let legacy = json!({"fork_id":fork_id,"attempt":1});
    let taken = extension(&f, shim_v4::PI_FORK_TAKE, legacy.clone()).await;
    assert_eq!(taken["question"], "Q");
    let mut answer = legacy;
    answer["message"] = message("stop", json!([{"type":"text", "text":"legacy answer"}]));
    extension(&f, shim_v4::PI_FORK_ANSWER, answer).await;
    assert_eq!(pending.await.unwrap().unwrap()["answer"], "legacy answer");
}

#[tokio::test]
async fn pi_fork_callbacks_cannot_join_a_successor_with_the_same_attempt_number() {
    let f = tools_fixture();
    let (_, core) = head(&f, true).await;
    let fork_id = prepare(&f, &core).await.unwrap();
    let first = start_tool_ask(&f, &core, tool_question(&fork_id, "a", "Q1"));
    let commands = until_commands(&f, 1).await;
    let old = run_from_command(&commands[0]);
    let take = take(&f, &fork_id, 1).await;
    assert_eq!(take["fork_tools"], true, "{take}");
    let session = &take["session"];
    let no_id = extension(
        &f,
        shim_v4::PI_FORK_TAKE,
        json!({"fork_id":fork_id,"attempt":1}),
    )
    .await;
    assert_eq!(no_id["refused"]["code"], "fork_not_asking");
    let mut stale = json!({"fork_id":fork_id,"attempt":1,"run_id":old,"step":1,
        "name":"read","tool_call_id":"call_a","arguments":{},"message":message("stop", json!([]))});
    assert_eq!(
        extension(&f, shim_v4::PI_FORK_STEP, stale.clone()).await["step"],
        1
    );
    assert_eq!(
        extension(&f, shim_v4::PI_FORK_REPORT, stale.clone()).await["accepted"],
        true
    );
    assert_eq!(
        extension(&f, shim_v4::PI_FORK_REPORT, stale.clone()).await["accepted"],
        false
    );
    extension(&f, shim_v4::PI_FORK_ANSWER, stale.clone()).await;
    let first = first.await.unwrap().unwrap();
    assert_eq!(first["usage"]["steps"], 1);
    assert_eq!(first["usage"]["input_tokens"], 12);

    let second = start_tool_ask(&f, &core, tool_question(&fork_id, "b", "Q2"));
    let commands = until_commands(&f, 2).await;
    let current = run_from_command(&commands[1]);
    assert_ne!(old, current);
    assert_eq!(
        extension(&f, shim_v4::PI_FORK_STEP, stale.clone()).await["refused"],
        "fork_not_asking"
    );
    assert_eq!(
        extension(&f, shim_v4::PI_FORK_REPORT, stale.clone()).await["accepted"],
        false
    );
    assert_eq!(
        extension(&f, shim_v4::PI_FORK_TOOL, stale.clone()).await["outcome"],
        "cancelled"
    );
    let routing =
        |run_id| json!({"op":"account_for","fork_session":session,"run_id":run_id,"refusals":true});
    assert_eq!(
        extension(&f, shim_v4::PI_ROUTING, routing(old)).await["refused"]["routing_code"],
        "fork_not_asking"
    );
    extension(&f, shim_v4::PI_FORK_ANSWER, stale.clone()).await;
    stale["run_id"] = json!(current);
    stale["message"] = message("stop", json!([{"type":"text","text":"fresh reply"}]));
    assert_eq!(
        extension(&f, shim_v4::PI_FORK_STEP, stale.clone()).await["step"],
        1
    );
    assert!(extension(&f, shim_v4::PI_ROUTING, routing(current))
        .await
        .get("refused")
        .is_none());
    assert_eq!(
        extension(&f, shim_v4::PI_FORK_REPORT, stale.clone()).await["accepted"],
        true
    );
    extension(&f, shim_v4::PI_FORK_ANSWER, stale).await;
    assert_eq!(second.await.unwrap().unwrap()["answer"], "fresh reply");
}

async fn real_tools_head(f: &Fixture, model: (&str, &str)) -> (RealPi, crate::runner::Binding) {
    let pi = start_real_pi_on(f, &[], None, model).await;
    let core = head_binding(&pi.session, CALLER);
    let plan = head_plan(false, false, false);
    let identity = crate::runner::plan::identity(plan.as_object().unwrap()).unwrap();
    call_as(
        &f.endpoint.runner,
        &core,
        "session.adopt",
        json!({"send_id":format!("adopt:{identity}"), "plan":plan}),
    )
    .await
    .unwrap();
    allow_head_forks(f, &core.session_ref().unwrap(), CALLER);
    (pi, core)
}

async fn bill_like_head(
    f: &Fixture,
    core: &crate::runner::Binding,
    pi: &RealPi,
    fork_id: &str,
    provider: &str,
    model: &str,
) -> (Arc<crate::payer::Payer>, crate::runner::fork::ForkRecord) {
    let payer = crate::payer::Payer::open(f._dir.path(), None).unwrap();
    f.endpoint.runner.enable_payer(payer.clone()).unwrap();
    let routing = crate::routing::tests::Fake::new();
    *routing.capabilities.lock().unwrap() = Some(["account_head_turn".into()].into());
    f.endpoint
        .runner
        .set_routing(crate::routing::Relay::new(routing));
    payer
        .insert(&[Row {
            attempt_id: "recorded-head-request".into(),
            harness: "pi".into(),
            session: pi.session.clone(),
            request_kind: "main".into(),
            step_ref: None,
            provider: provider.into(),
            model: model.into(),
            charge_basis: Some("subscription_included".into()),
            paid_credits: false,
            auth_selection: "c".into(),
            sign_in: None,
            account_ref: Some("a".into()),
            outcome: Some("completed".into()),
            provider_request_id: None,
            provider_response_id: None,
            usage_json: None,
            admission_id: None,
            run_id: None,
            turn_id: None,
        }])
        .unwrap();
    // The stand-in model has no auth plugin, so seed the head's account details.
    let reference = core.session_ref().unwrap();
    let db = store(f);
    let mut fork: crate::runner::fork::ForkRecord =
        db.read(&reference, |tx| tx.fork(fork_id)).unwrap().unwrap();
    fork.account = Some(crate::runner::fork::FrozenAccount {
        account_id: "a".into(),
        credential_id: "c".into(),
        provider: provider.into(),
        model: model.into(),
        head_key: reference.clone(),
    });
    db.write(&reference, |tx| tx.put_fork(fork_id, &fork.child, &fork))
        .unwrap();
    (payer, fork)
}

fn dispatched(f: &Fixture) -> Vec<(String, Value)> {
    f.provider
        .requests
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, call)| call.get("fork_id").is_some())
        .cloned()
        .collect()
}

async fn wait_for_probe<T>(mut ready: impl FnMut() -> Option<T>) -> T {
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if let Some(value) = ready() {
                return value;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the model/tool probe did not reach the expected state")
}

fn assert_fork_bills(
    rows: &[Value],
    fork: &crate::runner::fork::ForkRecord,
    expected_inputs: &[u64],
) {
    let rows: Vec<_> = rows
        .iter()
        .filter(|row| row["session"] == fork.child)
        .collect();
    assert_eq!(rows.len(), expected_inputs.len(), "{rows:?}");
    let mut run = None;
    for (index, (row, &input)) in rows.iter().zip(expected_inputs).enumerate() {
        assert_eq!(row["request_kind"], "fork_answer");
        assert_eq!(row["account_ref"], "a");
        assert_eq!(row["auth_selection"], "c");
        let (id, step) = row["attempt_id"]
            .as_str()
            .unwrap()
            .rsplit_once('/')
            .unwrap();
        assert!(id.starts_with("fork_run_"));
        assert_eq!(*run.get_or_insert(id), id);
        assert_eq!(step.parse::<usize>().unwrap(), index + 1);
        let usage: Value = serde_json::from_str(row["usage_json"].as_str().unwrap()).unwrap();
        assert_eq!(usage["usage_by_model"][0]["usage"]["input_tokens"], input);
    }
}

fn first_json_difference<'a>(
    path: &str,
    before: Option<&'a Value>,
    after: Option<&'a Value>,
) -> Option<(String, Option<&'a Value>, Option<&'a Value>)> {
    match (before, after) {
        (Some(Value::Object(before)), Some(Value::Object(after))) => before
            .keys()
            .chain(after.keys().filter(|key| !before.contains_key(*key)))
            .find_map(|key| {
                let key_segment = key.replace('~', "~0").replace('/', "~1");
                first_json_difference(
                    &format!("{path}/{key_segment}"),
                    before.get(key),
                    after.get(key),
                )
            }),
        (Some(Value::Array(before)), Some(Value::Array(after))) => {
            (0..before.len().max(after.len())).find_map(|index| {
                first_json_difference(
                    &format!("{path}/{index}"),
                    before.get(index),
                    after.get(index),
                )
            })
        }
        _ if before == after => None,
        _ => Some((path.to_string(), before, after)),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN) and python3"]
async fn real_pi_fork_tools_siblings_keep_the_head_bytes_and_bill_each_request() {
    let f = tools_fixture();
    let (mut pi, core) = real_tools_head(&f, ("probe", "probe-think")).await;
    let runner = &f.endpoint.runner;
    let role = call_as(runner, &core, ops::ROLE_DESCRIBE, json!({}))
        .await
        .unwrap();
    assert!(role["capabilities"]
        .as_array()
        .unwrap()
        .contains(&json!("fork_tools")));
    assert_eq!(role["fork_tools"], json!({"anthropic":"prefix"}));
    core_turn(runner, &core, &mut pi, "base", "FORK_BASE").await;
    let base = request_ending_with(pi.port, "FORK_BASE").unwrap();
    let fork_id = prepare(&f, &core).await.unwrap();
    core_turn(runner, &core, &mut pi, "after", "HEAD_AFTER_FORK").await;
    let after = request_ending_with(pi.port, "HEAD_AFTER_FORK").unwrap();
    // Pi can report that the turn has settled before the runner records it as completed.
    // Until then, the reply can be readable without being marked final in history.
    let sent = call_as(runner, &core, "send.status", json!({"send_id":"after"}))
        .await
        .unwrap();
    let run_id = &sent["run_id"];
    assert!(
        run_id.is_string(),
        "the head send did not name its run: {sent}"
    );
    let ended = run_end(runner, &core, run_id).await;
    assert_eq!(ended["state"], "completed", "{ended}");
    let (payer, fork) = bill_like_head(&f, &core, &pi, &fork_id, "probe", "probe-think").await;
    let journal = session_file(pi.root.path());
    let original = std::fs::read(&journal).unwrap();
    let history_before = call_as(runner, &core, "session.history", json!({"limit":50}))
        .await
        .unwrap();
    assert!(
        history_before["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|entry| &entry["run"]["run_id"] == run_id && entry["run"]["final"] == true),
        "head history did not mark the final reply for run {run_id} before the fork ask"
    );
    let mut live = runner
        .subscribe(&core, &json!({"from":"start"}))
        .await
        .unwrap();
    assert!(!runner.poll(&mut live).unwrap().is_empty());
    assert!(runner.poll(&mut live).unwrap().is_empty());
    let blocked = Arc::new(tokio::sync::Semaphore::new(0));
    *f.provider.tool_gate.lock().unwrap() = Some(blocked.clone());
    let mut question = tool_question(&fork_id, "pair", "FORK_PROBE_PAIR");
    question["framing"] = json!("Quick read only.");
    let pending = start_tool_ask(&f, &core, question.clone());
    let (provider, call) = wait_for_probe(|| dispatched(&f).first().cloned()).await;
    assert_eq!(provider, "aft");
    assert_eq!(call["name"], "read");
    assert_eq!(call["fork_id"], fork_id);
    assert_eq!(call["tool_call_id"], "fork_call_1_0");
    assert_eq!(call["arguments"], json!({}));
    assert!(call["call_key"].as_str().unwrap().starts_with("fork_run_"));
    let (run, _) = call["call_key"].as_str().unwrap().split_once('/').unwrap();
    assert_eq!(
        call["step"],
        json!({"message_id":format!("{run}/1"),"index":0,"earlier":[],"done":[]})
    );
    assert!(call["schema_pin"]
        .as_str()
        .is_some_and(|pin| !pin.is_empty()));
    assert_eq!(std::fs::read(&journal).unwrap(), original);
    assert!(
        runner.poll(&mut live).unwrap().is_empty(),
        "a waiting fork published to the head"
    );
    blocked.add_permits(1);
    let reply = tokio::time::timeout(Duration::from_secs(35), pending)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(reply["finish"], "end_turn", "{reply}");
    assert_eq!(reply["answer"], "FORK_PROBE_ANSWER", "{reply}");
    assert_eq!(reply["usage"]["steps"], 2);
    assert_eq!(reply["usage"]["input_tokens"], 43);
    assert_eq!(reply["usage"]["output_tokens"], 11);
    assert_eq!(
        dispatched(&f).len(),
        1,
        "the unlisted sibling must not dispatch"
    );
    assert_fork_bills(&until_rows(&payer, 3).await, &fork, &[21, 22]);
    assert_eq!(tool_ask(&f, &core, question).await, reply);
    assert_fork_bills(&payer_rows(&payer), &fork, &[21, 22]);
    let history_after = call_as(runner, &core, "session.history", json!({"limit":50}))
        .await
        .unwrap();
    if let Some((path, before, after)) =
        first_json_difference("", Some(&history_before), Some(&history_after))
    {
        let before = before.map_or_else(|| "<missing>".to_owned(), Value::to_string);
        let after = after.map_or_else(|| "<missing>".to_owned(), Value::to_string);
        panic!("head history differs at JSON pointer {path:?}: before={before}, after={after}");
    }
    assert_eq!(std::fs::read(&journal).unwrap(), original);
    assert!(
        runner.poll(&mut live).unwrap().is_empty(),
        "the finished fork published to the head"
    );

    let all = captures(pi.port);
    let sends = &all[2..];
    assert_eq!(sends.len(), 2, "{all:?}");
    assert!(
        fork_differences(&base, &sends[0], &after).is_empty(),
        "{:?}",
        fork_differences(&base, &sends[0], &after)
    );
    let initial = sends[0]["body"]["messages"].as_array().unwrap();
    assert_eq!(
        initial.last().unwrap()["content"],
        json!([{"type":"text","text":"Quick read only.\n\nFORK_PROBE_PAIR"}])
    );
    let continued = sends[1]["body"]["messages"].as_array().unwrap();
    assert_eq!(&continued[..initial.len()], initial);
    let mut body = sends[1]["body"].clone();
    body["messages"] = json!(initial);
    assert_eq!(
        body, sends[0]["body"],
        "only the suffix changes on continuation"
    );
    let [assistant, allowed, refused] = &continued[initial.len()..] else {
        panic!("{continued:?}")
    };
    assert_eq!(assistant["tool_calls"][0]["id"], allowed["tool_call_id"]);
    assert_eq!(assistant["tool_calls"][1]["id"], refused["tool_call_id"]);
    assert_eq!(allowed["content"], READ_RESULT);
    assert_eq!(refused["content"], REFUSAL);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN) and python3"]
async fn real_pi_fork_tools_eighth_reply_stops_without_an_unanswered_call_in_the_branch() {
    let f = tools_fixture();
    let (mut pi, core) = real_tools_head(&f, ("claude", "claude-opus-5-5")).await;
    let runner = &f.endpoint.runner;
    core_turn(runner, &core, &mut pi, "base", "FORK_BASE").await;
    let fork_id = prepare(&f, &core).await.unwrap();
    let request = tool_question(&fork_id, "loop", "FORK_PROBE_LOOP");
    let reply = tool_ask(&f, &core, request).await;
    assert_eq!(reply["finish"], "step_limit", "{reply}");
    assert_eq!(reply["answer"], "checking-8");
    assert_eq!(reply["usage"]["steps"], 8);
    assert_eq!(reply["usage"]["input_tokens"], 196);
    let all = captures(pi.port);
    assert_eq!(all.len(), 9, "only eight fork requests");
    let calls = dispatched(&f);
    assert_eq!(calls.len(), 7, "the eighth call is refused");
    let keys: std::collections::BTreeSet<_> = calls
        .iter()
        .map(|(_, call)| call["call_key"].as_str().unwrap())
        .collect();
    assert_eq!(keys.len(), 7);
    let tools = &all[1]["body"]["tools"];
    for send in &all[2..] {
        assert_eq!(&send["body"]["tools"], tools);
        assert_eq!(send["body"]["tool_choice"], all[1]["body"]["tool_choice"]);
    }
    let messages = all[8]["body"]["messages"].as_array().unwrap();
    let blocks = messages.last().unwrap()["content"].as_array().unwrap();
    assert_eq!(messages.last().unwrap()["role"], "user");
    assert_eq!(
        blocks.first().unwrap()["type"],
        "tool_result",
        "{messages:?}"
    );
    assert_eq!(blocks.first().unwrap()["tool_use_id"], "fork_call_7_0");
    assert_eq!(
        blocks.last().unwrap()["text"],
        "Answer now from what you have; no more tools."
    );
    let assistant = &messages[messages.len() - 2];
    assert_eq!(assistant["content"][0]["type"], "thinking");
    assert_eq!(assistant["content"][0]["signature"], "signature-7");

    let next = tool_ask(&f, &core, tool_question(&fork_id, "next", "FORK_NEXT")).await;
    assert_eq!(next["finish"], "end_turn");
    let sent = request_ending_with(pi.port, "FORK_NEXT").unwrap();
    let sent = sent["body"]["messages"].to_string();
    assert!(
        sent.contains("FORK_PROBE_LOOP") && sent.contains("checking-8"),
        "{sent}"
    );
    assert!(
        !sent.contains("fork_call_") && !sent.contains("Answer now"),
        "working transcript leaked: {sent}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN) and python3"]
async fn real_pi_fork_tools_timeout_withdraws_and_bills_the_completed_step_once() {
    let f = tools_fixture();
    let (mut pi, core) = real_tools_head(&f, ("probe", "probe-think")).await;
    let runner = &f.endpoint.runner;
    core_turn(runner, &core, &mut pi, "base", "FORK_BASE").await;
    let fork_id = prepare(&f, &core).await.unwrap();
    let (payer, fork) = bill_like_head(&f, &core, &pi, &fork_id, "probe", "probe-think").await;
    let first = tool_ask(&f, &core, tool_question(&fork_id, "kept", "FORK_KEPT")).await;
    assert_eq!(first["finish"], "end_turn");
    until_rows(&payer, 2).await;
    let blocked = Arc::new(tokio::sync::Semaphore::new(0));
    *f.provider.tool_gate.lock().unwrap() = Some(blocked.clone());
    let forks = f.endpoint.host.fork_flights();
    forks.set_test_ask_limit(Duration::from_secs(3));
    let question = tool_question(&fork_id, "timeout", "FORK_PROBE_TIMEOUT");
    let pending = start_tool_ask(&f, &core, question.clone());
    let (_, call) = wait_for_probe(|| dispatched(&f).first().cloned()).await;
    assert_eq!(call["name"], "read");
    let reply = tokio::time::timeout(Duration::from_secs(10), pending)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(reply["finish"], "model_error");
    assert_eq!(reply["answer"], "");
    assert_eq!(
        reply["usage"]["steps"], 1,
        "the reply was recorded before its tool wait: {reply}"
    );
    assert_eq!(reply["usage"]["input_tokens"], 21);
    assert_eq!(reply["usage"]["output_tokens"], 5);
    let withdraw = wait_for_probe(|| {
        f.provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .find(|(_, req)| req["name"] == "tool.withdraw")
            .cloned()
    })
    .await;
    assert_eq!(withdraw.0, "aft");
    assert_eq!(withdraw.1["arguments"]["call_key"], call["call_key"]);
    let rows = until_rows(&payer, 3).await;
    let run_id = call["call_key"]
        .as_str()
        .unwrap()
        .split('/')
        .next()
        .unwrap();
    let timeout: Vec<_> = rows
        .into_iter()
        .filter(|row| row["attempt_id"] == format!("{run_id}/1"))
        .collect();
    assert_fork_bills(&timeout, &fork, &[21]);

    blocked.add_permits(1);
    let before = captures(pi.port).len();
    assert_eq!(tool_ask(&f, &core, question).await, reply);
    assert_eq!(captures(pi.port).len(), before);
    assert_eq!(payer_rows(&payer).len(), 3);
    forks.set_test_ask_limit(Duration::from_secs(30));
    let next = tool_ask(&f, &core, tool_question(&fork_id, "next", "FORK_NEXT")).await;
    assert_eq!(next["finish"], "end_turn");
    let sent = request_ending_with(pi.port, "FORK_NEXT").unwrap()["body"]["messages"].to_string();
    assert!(
        sent.contains("FORK_KEPT") && sent.contains("PROBE_DONE"),
        "{sent}"
    );
    assert!(
        !sent.contains("FORK_PROBE_TIMEOUT") && !sent.contains("fork_call_"),
        "{sent}"
    );
    assert_eq!(dispatched(&f).len(), 1);
}
