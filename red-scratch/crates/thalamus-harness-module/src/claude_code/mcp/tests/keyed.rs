//! Calls through the module's own lane, keyed as Claude Code's calls are: recorded before
//! their provider sees them, answered from their records when asked again, refused unrun
//! when their key can't be told, and stopped (or, when an earlier run of the module sent
//! them, set to "may have run") when the session's run is cancelled. Claude Code's own
//! part (which response made a `tool_use` id) is the test's [`Keys`]; the host's reading
//! of it is tested with the host.
use super::*;
use crate::runner::store::tool_call_records::{CallState, ToolCallRecord};

/// A `bash` call of the hosted session's plan as Claude Code asks for it: the model's
/// `tool_use` id and the command.
fn bash_call(tool_use: &str, command: &str) -> Value {
    json!({"name": "bash", "arguments": {"command": command},
        "_meta": {TOOL_USE_ID: tool_use, "progressToken": 1}})
}

/// The result a call is answered: the last message of its stream, or the one JSON answer
/// a call refused before it starts gets.
async fn answer_of(url: String, token: String, id: u64, params: Value) -> Value {
    let (_, _, body) = exchange(
        &url,
        request(
            Method::POST,
            Some(&token),
            &message("tools/call", json!(id), params),
        ),
    )
    .await;
    if let Ok(answer) = serde_json::from_str::<Value>(&body) {
        return answer["result"].clone();
    }
    events(&body)
        .pop()
        .unwrap_or_else(|| panic!("no answer: {body}"))["result"]
        .clone()
}

fn text(text: &str) -> Value {
    json!({"content": [{"type": "text", "text": text}]})
}

#[tokio::test]
async fn mid_run_removed_tool_returns_the_code_and_removal_sentence() {
    check_mid_run_refusal("Tool \"bash\" is no longer available. Do not call it.").await;
}

#[tokio::test]
async fn mid_run_removed_tool_returns_the_move_into_code_programs_sentence() {
    check_mid_run_refusal("Tool \"bash\" is now available only inside code programs. Call it as tools.bash from codemode, not directly.").await;
}

async fn check_mid_run_refusal(reason: &'static str) {
    let hosted = hosted("claude-session-1").await;
    let served = serve().await;
    let keys = Arc::new(Keys::default());
    let token = served.server.admit(
        &hosted.session,
        Arc::new(Without(
            hosted.tools(&hosted.lane, &keys),
            "bash",
            Some(reason),
        )),
    );
    assert_eq!(
        answer_of(
            served.listener.url.clone(),
            token,
            1,
            bash_call("toolu_new", "deploy")
        )
        .await,
        json!({"content": [{"type": "text", "text": reason}],
            "isError": true, "_meta": {"code": "tool_not_selected"}}),
    );
    assert_eq!(hosted.runs("bash"), 0);
}

/// A session's plan tools once a plan change dropped `tool` from its plan.
struct Without(Arc<dyn PlanTools>, &'static str, Option<&'static str>);

#[async_trait::async_trait]
impl PlanTools for Without {
    fn mid_run_removal_reason(&self, name: &str) -> Result<Option<String>, &'static str> {
        Ok(self.2.filter(|_| self.1 == name).map(str::to_owned))
    }

    async fn list(&self) -> Result<Vec<Value>, &'static str> {
        Ok(self
            .0
            .list()
            .await?
            .into_iter()
            .filter(|tool| tool["name"] != self.1)
            .collect())
    }
    async fn key(&self, tool_use: &str) -> Result<CallKey, &'static str> {
        self.0.key(tool_use).await
    }
    async fn step(&self, step: CallStep, call: &Value) -> Result<Value, &'static str> {
        self.0.step(step, call).await
    }
}

impl Hosted {
    /// The session's plan tools on `lane`, keyed by `keys`, as a process started for the
    /// session is served them.
    fn tools(&self, lane: &Arc<ModuleLane>, keys: &Arc<Keys>) -> Arc<dyn PlanTools> {
        lane.session(
            &self.reference,
            &self.session,
            self.host.clone(),
            "plan",
            keys.clone(),
        )
    }

    /// The module started again: a lane of its own over the same store, which takes up
    /// the calls the session's host left out.
    fn restarted(&self) -> Arc<ModuleLane> {
        ModuleLane::with_host(
            self.runner.clone(),
            self.ledger.clone(),
            Some(self.host.clone()),
        )
    }

    /// The call keys the provider was sent with each request to run `tool`, in order.
    fn sent_keys(&self, tool: &str) -> Vec<String> {
        self.provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, body)| body["name"] == tool)
            .map(|(_, body)| body["call_key"].as_str().unwrap_or_default().to_owned())
            .collect()
    }

    fn runs(&self, tool: &str) -> usize {
        self.sent_keys(tool).len()
    }

    fn record(&self, key: &str) -> Option<ToolCallRecord> {
        self.runner.tool_call_record(&self.reference, key).unwrap()
    }

    /// What `aft`'s `bash` answers when it runs.
    fn bash_answers(&self, reply: Value) {
        self.provider
            .tool_replies
            .lock()
            .unwrap()
            .insert(("aft".into(), "bash".into()), reply);
    }

    /// Ask for `call` (the lane's call, with its key) in an earlier run of the module,
    /// which ends as soon as `until` holds: its runtime stops every task it started where
    /// it is, as the end of the module's process would.
    fn earlier_run(&self, call: Value, until: impl Fn() -> bool + Send + 'static) {
        let (runner, ledger, host) = (self.runner.clone(), self.ledger.clone(), self.host.clone());
        let (reference, session) = (self.reference.clone(), self.session.clone());
        std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async move {
                let lane = ModuleLane::new(runner, ledger);
                let tools = lane.session(
                    &reference,
                    &session,
                    host,
                    "plan",
                    Arc::new(Keys::default()),
                );
                tokio::spawn(async move {
                    let _ = tools.step(CallStep::Start, &call).await;
                });
                tokio::time::timeout(Duration::from_secs(10), async {
                    while !until() {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                })
                .await
                .expect("the earlier run got as far as the test needs");
            });
            drop(runtime);
        })
        .join()
        .unwrap();
    }

    /// A late result for the call its provider was sent as `key`, kept on its feed, as the
    /// provider writes one for this module and the session's scope.
    fn late_result(&self, key: &str, answer: &str) {
        let mut late = self.provider.late.lock().unwrap();
        let event = format!("event-{}", late.len());
        late.push(json!({
            "kind": "result", "owner": "reserved:core", "ref": "claude-code-mcp-test",
            "scope_epoch": 1,
            "custodian": format!("reserved:{}", crate::MODULE_ID),
            "call_key": key, "event_id": event, "settled_at": 1,
            "result": text(answer),
        }));
    }
}

/// The lane's own form of a `bash` call keyed `msg_test/<tool_use>`, as [`Keys`] keys it.
fn lane_call(tool_use: &str, command: &str) -> Value {
    json!({"call_id": tool_use, "call_key": format!("msg_test/{tool_use}"), "tool": "bash",
        "args": {"command": command}})
}

/// A call is recorded before its provider sees it, and runs once however Claude Code asks
/// for its key again: on a new connection after its own dropped, from a process started
/// again for the session (`--resume`) while the call still runs, and after a module
/// restart that lost which response made it. Each is answered the call's one result, also
/// once the plan no longer offers its tool, while a new call of that tool is refused. A
/// repeat of the key with other arguments is refused too.
#[tokio::test]
async fn a_repeated_call_key_runs_once_and_is_answered_its_stored_result() {
    let hosted = hosted("claude-session-1").await;
    hosted.bash_answers(text("DEPLOYED"));
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *hosted.provider.tool_gate.lock().unwrap() = Some(gate.clone());
    let served = serve().await;
    let url = served.listener.url.clone();
    let keys = Arc::new(Keys::default());
    keys.set
        .lock()
        .unwrap()
        .insert("toolu_deploy".into(), Ok("msg_deploy/toolu_deploy".into()));
    let first = served
        .server
        .admit(&hosted.session, hosted.tools(&hosted.lane, &keys));
    let (response, connection) = send(
        &url,
        request(
            Method::POST,
            Some(&first),
            &message("tools/call", json!(1), bash_call("toolu_deploy", "deploy")),
        ),
    )
    .await;
    let mut body = response.into_body();
    read_until(&mut body, |text| text.contains("notifications/progress")).await;
    eventually("the provider has the call", || hosted.runs("bash") == 1).await;
    let record = hosted
        .record("msg_deploy/toolu_deploy")
        .expect("the call was recorded before its provider saw it");
    assert_eq!(record.state, CallState::Dispatched);
    assert_eq!(hosted.sent_keys("bash"), ["msg_deploy/toolu_deploy"]);
    // The connection drops under the call, which runs on; Claude Code asks for it again.
    connection.abort();
    drop(body);
    let (again, _again) = send(
        &url,
        request(
            Method::POST,
            Some(&first),
            &message("tools/call", json!(2), bash_call("toolu_deploy", "deploy")),
        ),
    )
    .await;
    let mut again = again.into_body();
    read_until(&mut again, |text| text.contains("notifications/progress")).await;
    // The process exits and is started again with `--resume` while the call runs.
    served.server.revoke(&hosted.session, &first);
    let resumed = served
        .server
        .admit(&hosted.session, hosted.tools(&hosted.lane, &keys));
    let after_resume = tokio::spawn(answer_of(
        url.clone(),
        resumed.clone(),
        1,
        bash_call("toolu_deploy", "deploy"),
    ));
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(hosted.runs("bash"), 1, "a repeat ran the call again");
    gate.add_permits(10);
    let (rest, ended) = read_until(&mut again, |_| false).await;
    assert!(ended);
    assert_eq!(
        events(&rest).pop().unwrap()["result"],
        text("DEPLOYED"),
        "{rest}"
    );
    assert_eq!(after_resume.await.unwrap(), text("DEPLOYED"));
    // The module restarts: a new lane, and keys read again (the gateway's record of which
    // response made the call is gone; the session file gives the same key).
    let restarted = hosted.restarted();
    let keys = Arc::new(Keys::default());
    keys.set
        .lock()
        .unwrap()
        .insert("toolu_deploy".into(), Ok("msg_deploy/toolu_deploy".into()));
    let after_restart = served
        .server
        .admit(&hosted.session, hosted.tools(&restarted, &keys));
    assert_eq!(
        answer_of(
            url.clone(),
            after_restart,
            1,
            bash_call("toolu_deploy", "deploy")
        )
        .await,
        text("DEPLOYED")
    );
    // A plan change drops `bash`: the recorded call is still answered its result, and a
    // new call of the tool is refused.
    let dropped = served.server.admit(
        &hosted.session,
        Arc::new(Without(hosted.tools(&restarted, &keys), "bash", None)),
    );
    assert_eq!(
        answer_of(
            url.clone(),
            dropped.clone(),
            1,
            bash_call("toolu_deploy", "deploy")
        )
        .await,
        text("DEPLOYED")
    );
    assert_eq!(
        answer_of(
            url.clone(),
            dropped.clone(),
            2,
            bash_call("toolu_new", "deploy")
        )
        .await,
        reply::refusal("tool_not_selected")
    );
    // The key asked for with other arguments names another call.
    assert_eq!(
        answer_of(url.clone(), dropped, 3, bash_call("toolu_deploy", "rm -rf")).await,
        reply::refusal("call_key_conflict")
    );
    assert_eq!(hosted.runs("bash"), 1, "the call ran more than once");
    let record = hosted.record("msg_deploy/toolu_deploy").unwrap();
    assert_eq!(record.state, CallState::Done);
    assert_eq!(hosted.record("msg_test/toolu_new"), None);
}

/// A call whose key can't be told is refused unrun, with the fixed text the model reads,
/// and nothing recorded: its `tool_use` id came from two responses, or from none the
/// session knows. A call with no record whose result Claude Code already stored ran
/// before, so it is refused as no longer held.
#[tokio::test]
async fn a_call_without_a_key_or_whose_result_is_stored_is_refused_unrun() {
    assert_eq!(AMBIGUOUS, "thalamus: tool_use id is ambiguous; not run");
    assert_eq!(NOT_FOUND, "thalamus: tool_use id not found; not run");
    let hosted = hosted("claude-session-1").await;
    hosted.bash_answers(text("RAN"));
    let served = serve().await;
    let keys = Arc::new(Keys::default());
    {
        let mut set = keys.set.lock().unwrap();
        set.insert("toolu_twice".into(), Err(Unkeyed::Ambiguous));
        set.insert("toolu_unknown".into(), Err(Unkeyed::NotFound));
        set.insert("toolu_old".into(), Ok("msg_old/toolu_old".into()));
    }
    keys.stored
        .lock()
        .unwrap()
        .insert("msg_old/toolu_old".into());
    let token = served
        .server
        .admit(&hosted.session, hosted.tools(&hosted.lane, &keys));
    for (id, (tool_use, refusal)) in [
        ("toolu_twice", AMBIGUOUS),
        ("toolu_unknown", NOT_FOUND),
        ("toolu_old", NO_LONGER_HELD),
    ]
    .into_iter()
    .enumerate()
    {
        assert_eq!(
            answer_of(
                served.listener.url.clone(),
                token.clone(),
                id as u64,
                bash_call(tool_use, "deploy")
            )
            .await,
            reply::refusal(refusal),
            "{tool_use}"
        );
    }
    assert_eq!(hosted.runs("bash"), 0, "a call without a key ran");
    for key in [
        "msg_test/toolu_twice",
        "msg_test/toolu_unknown",
        "msg_old/toolu_old",
    ] {
        assert_eq!(hosted.record(key), None, "{key}");
    }
}

/// A call that the run's last allowed step (`stop_when.max_steps`) makes is refused unrun
/// with the fixed text the model reads, and nothing is recorded, though nothing of the
/// step is stored yet: its step comes from the session's own numbering of the run's
/// responses ([`CallKeys::step_of`]). The session's keys are told of the refusal, with the
/// answer the model reads. A call of an earlier step runs, and so does one of a response
/// the session never numbered.
#[tokio::test]
async fn a_call_of_the_runs_last_allowed_step_is_refused_unrun() {
    use crate::opencode2::endpoint::NOT_EXECUTED_AT_STEP_LIMIT;
    let hosted = hosted("claude-session-1").await;
    hosted.bash_answers(text("RAN"));
    hosted
        .runner
        .freeze_run_limits(&hosted.reference, None, Some(2));
    let served = serve().await;
    let keys = Arc::new(Keys::default());
    {
        let mut set = keys.set.lock().unwrap();
        set.insert("toolu_first".into(), Ok("msg_first/toolu_first".into()));
        set.insert("toolu_last".into(), Ok("msg_last/toolu_last".into()));
        set.insert("toolu_unseen".into(), Ok("msg_unseen/toolu_unseen".into()));
    }
    {
        let mut steps = keys.steps.lock().unwrap();
        steps.insert("msg_first".into(), 1);
        steps.insert("msg_last".into(), 2);
    }
    let token = served
        .server
        .admit(&hosted.session, hosted.tools(&hosted.lane, &keys));
    let url = served.listener.url.clone();
    assert_eq!(
        answer_of(
            url.clone(),
            token.clone(),
            1,
            bash_call("toolu_last", "deploy")
        )
        .await,
        reply::refusal(NOT_EXECUTED_AT_STEP_LIMIT)
    );
    assert_eq!(hosted.runs("bash"), 0, "the last step's call ran");
    assert_eq!(hosted.record("msg_last/toolu_last"), None);
    assert_eq!(
        *keys.refused.lock().unwrap(),
        [(
            "msg_last/toolu_last".to_owned(),
            reply::refusal(NOT_EXECUTED_AT_STEP_LIMIT)["content"].clone()
        )]
    );
    assert_eq!(
        answer_of(
            url.clone(),
            token.clone(),
            2,
            bash_call("toolu_first", "deploy")
        )
        .await,
        text("RAN")
    );
    assert_eq!(
        answer_of(url, token, 3, bash_call("toolu_unseen", "deploy")).await,
        text("RAN")
    );
    assert_eq!(
        hosted.sent_keys("bash"),
        ["msg_first/toolu_first", "msg_unseen/toolu_unseen"]
    );
    assert_eq!(
        keys.refused.lock().unwrap().len(),
        1,
        "a call that ran was refused"
    );
}

/// A cancel of the session's run, or an interrupting send, stops each call the session
/// still has out, through the lane the call runs in: its provider's running request is
/// cancelled and the call's outcome recorded, which a repeat of its key is answered.
#[tokio::test]
async fn stopping_the_sessions_calls_stops_a_running_call_in_its_lane() {
    let hosted = hosted("claude-session-1").await;
    hosted.bash_answers(text("NEVER"));
    *hosted.provider.tool_gate.lock().unwrap() = Some(Arc::new(tokio::sync::Semaphore::new(0)));
    let served = serve().await;
    let keys = Arc::new(Keys::default());
    let token = served
        .server
        .admit(&hosted.session, hosted.tools(&hosted.lane, &keys));
    let running = tokio::spawn(answer_of(
        served.listener.url.clone(),
        token.clone(),
        1,
        bash_call("toolu_long", "sleep 1000"),
    ));
    eventually("the provider has the call", || hosted.runs("bash") == 1).await;
    hosted.lane.stop_calls(&hosted.reference).await;
    let answer = running.await.unwrap();
    assert_eq!(answer["isError"], true, "{answer}");
    let record = hosted.record("msg_test/toolu_long").unwrap();
    assert_eq!(record.state, CallState::Done);
    assert_eq!(
        record.outcome.as_ref().unwrap()["outcome"],
        "cancelled",
        "{record:?}"
    );
    let again = answer_of(
        served.listener.url.clone(),
        token,
        2,
        bash_call("toolu_long", "sleep 1000"),
    )
    .await;
    assert_eq!(again, answer);
    assert_eq!(hosted.runs("bash"), 1);
}

/// A call its provider holds (waiting on a person's approval, say) when the session's turn
/// is stopped, as `session.stop_all` stops it, is withdrawn from its provider. Claude Code
/// stops waiting for the call, and the provider answers the withdrawal only afterwards:
/// the call ran after all, and its result settles the call's record. A repeat of the
/// call's key is answered from the record, that result, and the call never runs again.
#[tokio::test]
async fn a_held_call_stopped_then_settled_late_is_answered_from_its_record() {
    let hosted = hosted("claude-session-1").await;
    hosted.bash_answers(json!({"content": [{"type": "text", "text": "Waiting."}], "held": {"reason": "awaiting_consent"}}));
    hosted
        .provider
        .result_formats
        .lock()
        .unwrap()
        .insert(("aft".into(), "bash".into()), "tool-result/v1".into());
    let ran = json!({"answer": "completed", "result_retained": true,
        "result": text("DEPLOYED AFTER THE STOP")});
    hosted
        .provider
        .tool_replies
        .lock()
        .unwrap()
        .insert(("aft".into(), "tool.withdraw".into()), ran.clone());
    let served = serve().await;
    let keys = Arc::new(Keys::default());
    let token = served
        .server
        .admit(&hosted.session, hosted.tools(&hosted.lane, &keys));
    let key = "msg_test/toolu_held";
    let first = tokio::spawn(answer_of(
        served.listener.url.clone(),
        token.clone(),
        1,
        bash_call("toolu_held", "deploy"),
    ));
    eventually("the provider holds the call", || {
        hosted
            .record(key)
            .is_some_and(|record| record.state == CallState::Held)
    })
    .await;
    // The provider answers the withdrawal only once the test lets it.
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *hosted.provider.tool_gate.lock().unwrap() = Some(gate.clone());
    let withdrawals = || {
        hosted
            .provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, body)| body["name"] == "tool.withdraw")
            .count()
    };
    hosted.lane.stop_calls(&hosted.reference).await;
    eventually("the call was withdrawn", || withdrawals() == 1).await;
    // Claude Code stops waiting for the call and writes its own result for it.
    first.abort();
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(hosted.record(key).unwrap().state, CallState::Held);
    gate.add_permits(1);
    eventually("the provider's late answer settled the call", || {
        hosted
            .record(key)
            .is_some_and(|record| record.state == CallState::Done)
    })
    .await;
    let record = hosted.record(key).unwrap();
    assert_eq!(record.withdrawal, Some(ran));
    assert_eq!(
        record.outcome,
        Some(json!({"outcome": "completed", "result": text("DEPLOYED AFTER THE STOP")}))
    );
    assert_eq!(
        answer_of(
            served.listener.url.clone(),
            token,
            2,
            bash_call("toolu_held", "deploy")
        )
        .await,
        text("DEPLOYED AFTER THE STOP")
    );
    assert_eq!(hosted.runs("bash"), 1);
    assert_eq!(withdrawals(), 1);
}

/// After a module restart, a cancel that reaches a call its provider holds for an earlier
/// run of the module doesn't claim the call stopped: nothing here can reach it. Its record
/// says it may have run, which a repeat of its key is answered, and the result its
/// provider still delivers later settles it.
#[tokio::test]
async fn a_cancel_after_a_restart_sets_an_earlier_runs_held_call_unknown_and_its_late_result_settles_it(
) {
    let hosted = hosted("claude-session-1").await;
    hosted.bash_answers(json!({"content": [{"type": "text", "text": "Waiting."}], "held": {"reason": "awaiting_consent"}}));
    hosted
        .provider
        .result_formats
        .lock()
        .unwrap()
        .insert(("aft".into(), "bash".into()), "tool-result/v1".into());
    let key = "msg_test/toolu_held";
    let (runner, reference) = (hosted.runner.clone(), hosted.reference.clone());
    hosted.earlier_run(lane_call("toolu_held", "deploy"), move || {
        runner
            .tool_call_record(&reference, key)
            .unwrap()
            .is_some_and(|record| record.state == CallState::Held)
    });
    let restarted = hosted.restarted();
    restarted.stop_calls(&hosted.reference).await;
    let record = hosted.record(key).unwrap();
    assert_eq!(record.state, CallState::Unknown, "{record:?}");
    let served = serve().await;
    let token = served.server.admit(
        &hosted.session,
        hosted.tools(&restarted, &Arc::new(Keys::default())),
    );
    let lost = answer_of(
        served.listener.url.clone(),
        token.clone(),
        1,
        bash_call("toolu_held", "deploy"),
    )
    .await;
    assert!(
        lost.to_string().contains("result_lost"),
        "a repeat is told the call may have run: {lost}"
    );
    // The provider still delivers the call's result, which the restarted module was
    // waiting for since its start.
    hosted.late_result(key, "DEPLOYED LATE");
    eventually("the late result settled the call", || {
        hosted
            .record(key)
            .is_some_and(|record| record.state == CallState::Done)
    })
    .await;
    assert_eq!(
        answer_of(
            served.listener.url.clone(),
            token,
            2,
            bash_call("toolu_held", "deploy")
        )
        .await,
        text("DEPLOYED LATE")
    );
    assert_eq!(hosted.runs("bash"), 1);
}

/// A lost read-only call is retried once under a fresh key when Claude Code asks for it again,
/// not before. A later restart replays that result without sending another call.
#[tokio::test]
async fn a_lost_pure_call_is_sent_again_once_when_claude_code_asks() {
    let hosted = hosted("claude-session-1").await;
    *hosted.provider.execution_modes.lock().unwrap() = vec![(
        "aft".into(),
        "bash".into(),
        subc_protocol::manifest::ExecutionMode::Pure,
    )];
    hosted.bash_answers(text("READ"));
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *hosted.provider.tool_gate.lock().unwrap() = Some(gate.clone());
    let provider = hosted.provider.clone();
    hosted.earlier_run(lane_call("toolu_read", "cat notes"), move || {
        provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .any(|(_, body)| body["name"] == "bash")
    });
    gate.add_permits(10);
    let restarted = hosted.restarted();
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(hosted.sent_keys("bash"), ["msg_test/toolu_read"]);
    let inherited = hosted.record("msg_test/toolu_read").unwrap();
    assert_eq!(
        (inherited.dispatches, inherited.state),
        (1, CallState::Dispatched)
    );
    assert_eq!(inherited.outcome, None);
    let served = serve().await;
    let keys = Arc::new(Keys::default());
    let token = served
        .server
        .admit(&hosted.session, hosted.tools(&restarted, &keys));
    assert_eq!(
        answer_of(
            served.listener.url.clone(),
            token,
            1,
            bash_call("toolu_read", "cat notes")
        )
        .await,
        text("READ")
    );
    let again = hosted.restarted();
    let token = served
        .server
        .admit(&hosted.session, hosted.tools(&again, &keys));
    assert_eq!(
        answer_of(
            served.listener.url.clone(),
            token,
            1,
            bash_call("toolu_read", "cat notes")
        )
        .await,
        text("READ")
    );
    assert_eq!(
        hosted.sent_keys("bash"),
        ["msg_test/toolu_read", "msg_test/toolu_read#rerun-1"]
    );
    let record = hosted.record("msg_test/toolu_read").unwrap();
    assert_eq!((record.dispatches, record.state), (2, CallState::Done));
}
