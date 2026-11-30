use super::*;
use crate::runner::store::tool_call_records::ToolCallRecord;

fn seed(hosted: &Hosted, call: &Value, scope: &crate::management::SessionScope) -> ToolCallRecord {
    let key = call["call_key"].as_str().unwrap().to_owned();
    let record = ToolCallRecord {
        tool_route: None,
        call_key: key.clone(),
        tool_call_id: call["call_id"].as_str().unwrap().to_owned(),
        incarnation: "previous-instance".into(),
        provider: "aft".into(),
        tool: "bash".into(),
        schema_pin: "original-schema".into(),
        args_digest: super::super::durable::args_digest(&call["args"]),
        args: None,
        execution_mode: Some("mutating".into()),
        scope: serde_json::to_string(scope).unwrap(),
        deadline_at: crate::now().0 + 2_000_000,
        state: CallState::Dispatched,
        outcome: None,
        provider_key: key,
        dispatches: 1,
        withdrawal: None,
    };
    assert!(hosted
        .runner
        .record_tool_call(&hosted.reference, &record)
        .unwrap());
    record
}

fn scope(hosted: &Hosted) -> crate::management::SessionScope {
    hosted
        .runner
        .session(&hosted.reference)
        .unwrap()
        .unwrap()
        .launch
        .scope
        .unwrap()
}

async fn wait(hosted: &Hosted, tools: &Arc<HeadTools>, call: &Value) -> Value {
    wait_within(hosted, tools, call, Duration::from_secs(8)).await
}

async fn wait_within(
    hosted: &Hosted,
    tools: &Arc<HeadTools>,
    call: &Value,
    limit: Duration,
) -> Value {
    tokio::time::timeout(limit, async {
        loop {
            let reply = hosted.call_on(tools, ToolOp::Wait, call).await.unwrap();
            if reply["pending"] != true {
                return reply;
            }
        }
    })
    .await
    .expect("the inherited call did not settle")
}

fn withdraws(hosted: &Hosted) -> Vec<Value> {
    hosted
        .provider
        .requests
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, body)| body["name"] == "tool.withdraw")
        .map(|(module, body)| {
            assert_eq!(module, "aft");
            body.clone()
        })
        .collect()
}

#[tokio::test(start_paused = true)]
async fn inherited_withdrawal_log_omits_the_provider_reply() {
    for (reply, kind) in [
        (
            r#"{"answer":"completed","result":"WITHDRAWAL_REPLY_SECRET"}"#,
            "bad_member",
        ),
        (r#"{"answer":"WITHDRAWAL_REPLY_SECRET"}"#, "unclassified"),
    ] {
        let hosted = hosted().await;
        let call = bash("call_inherited", json!({"command":"touch notes"}));
        let record = seed(&hosted, &call, &scope(&hosted));
        hosted.provider.withdraw_replies.lock().unwrap().insert(
            "aft".into(),
            [Ok(serde_json::from_str(reply).unwrap())].into(),
        );
        let log = crate::native_tools::test_log::Log::default();
        let _capture = log.enter();
        let tools = hosted.restarted();
        tokio::time::timeout(Duration::from_secs(8), async {
            while !hosted
                .provider
                .requests
                .lock()
                .unwrap()
                .iter()
                .any(|(module, body)| module == "aft" && body["name"] == "late_results")
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();

        let events = log.events("an inherited call's withdrawal returned an unreadable answer");
        assert_eq!(events.len(), 1);
        let logged = &events[0];
        assert!(!logged.to_string().contains("WITHDRAWAL_REPLY_SECRET"));
        assert!(logged.get("answer").is_none());
        assert_eq!(logged["decode_kind"], kind);
        assert_eq!(logged["reply_bytes"], reply.len());
        hosted.late_result(&record.call_key, "LATE RESULT");
        wait(&hosted, &tools, &call).await;
    }
}

fn route_error(code: &str) -> Outcome {
    Outcome::ProviderError {
        code: code.into(),
        message: code.into(),
        detail: Value::Null,
    }
}

#[tokio::test(start_paused = true)]
async fn withdraw_pending_stays_open_until_the_provider_confirms_it() {
    let hosted = hosted().await;
    hosted.bash_answers(json!({"held": {"reason": "awaiting_consent"}}));
    hosted
        .provider
        .result_formats
        .lock()
        .unwrap()
        .insert(("aft".into(), "bash".into()), "tool-result/v1".into());
    let pending = Outcome::ProviderError {
        code: "withdraw_pending".into(),
        message: "stop not confirmed".into(),
        detail: json!({"retry_after_ms": 5_000}),
    };
    let final_answer = json!({"answer":"withdrawn"});
    hosted.provider.withdraw_replies.lock().unwrap().insert(
        "aft".into(),
        [
            Err(pending),
            Err(Outcome::DeadlineExceeded),
            Err(route_error("module_warming")),
            Err(route_error("withdraw_pending")),
            Ok(final_answer.clone()),
        ]
        .into(),
    );
    let call = bash("withdraw_pending", json!({"command":"touch notes"}));
    let key = call["call_key"].as_str().unwrap();
    let execute = hosted.execute(call.clone()).await.unwrap();
    assert_eq!(execute, json!({"pending": true}));
    assert_eq!(hosted.record(key).unwrap().state, CallState::Held);
    assert_eq!(
        hosted.call_on(&hosted.tools, ToolOp::Cancel, &call).await,
        Ok(json!({"accepted": true}))
    );
    tokio::time::sleep(Duration::from_millis(2_000)).await;
    assert_eq!(withdraws(&hosted).len(), 1, "retried before the delay hint");
    let record = hosted.record(key).unwrap();
    assert_eq!(record.state, CallState::Held);
    let saved = record.withdrawal.unwrap();
    assert_eq!(saved["unanswered"], "withdraw_pending");
    assert!(saved["retry_at"].as_u64().is_some());
    assert_eq!(record.outcome, None);

    let answer = wait_within(&hosted, &hosted.tools, &call, Duration::from_secs(20)).await;
    assert_eq!(answer["result"], json!({"outcome":"cancelled"}));
    let record = hosted.record(key).unwrap();
    assert_eq!(record.state, CallState::Done);
    assert_eq!(record.withdrawal, Some(final_answer));
    assert_eq!(record.outcome.as_ref(), Some(&answer["result"]));
    let request = json!({"name":"tool.withdraw", "arguments":{"call_key":key}});
    assert_eq!(withdraws(&hosted), vec![request; 5]);
}

#[tokio::test(start_paused = true)]
async fn restart_resumes_withdraw_pending_instead_of_waiting_for_a_late_result() {
    let hosted = hosted().await;
    let call = bash("withdraw_pending_restart", json!({"command":"touch notes"}));
    let mut original_scope = scope(&hosted);
    original_scope.epoch += 1;
    let record = seed(&hosted, &call, &original_scope);
    assert!(hosted
        .runner
        .tool_call_held(
            &hosted.reference,
            &record.call_key,
            &record.incarnation,
            record.dispatches
        )
        .unwrap());
    assert!(hosted
        .runner
        .record_withdrawal(
            &hosted.reference,
            &record.call_key,
            &record.incarnation,
            record.dispatches,
            &json!({"unanswered":"withdraw_pending"}),
        )
        .unwrap());
    let final_answer = json!({"answer":"withdrawn"});
    hosted.provider.withdraw_replies.lock().unwrap().insert(
        "aft".into(),
        [Err(Outcome::DeadlineExceeded), Ok(final_answer.clone())].into(),
    );

    let tools = hosted.restarted();
    let answer = wait(&hosted, &tools, &call).await;
    assert_eq!(answer["result"], json!({"outcome":"cancelled"}));
    let saved = hosted.record(&record.call_key).unwrap();
    assert_eq!(saved.state, CallState::Done);
    assert_eq!(saved.withdrawal, Some(final_answer));
    assert_eq!(saved.outcome.as_ref(), Some(&answer["result"]));
    assert_eq!(saved.dispatches, 1);
    assert_eq!(hosted.runs("bash"), 0);
    assert_eq!(
        withdraws(&hosted),
        vec![
            json!({"name":"tool.withdraw", "arguments": {
                "call_key":record.provider_key, "carrier":format!("reserved:{}", crate::MODULE_ID)
            }});
            2
        ],
    );
    assert!(hosted
        .provider
        .opened
        .lock()
        .unwrap()
        .iter()
        .any(|(module, bind, scope)| {
            module == "aft" && bind.as_deref() == Some(SESSION) && scope == &original_scope
        }));
}

#[tokio::test(start_paused = true)]
async fn inherited_dispatch_withdraw_settles_each_decisive_answer_before_reply() {
    let retained = json!({"content":[{"type":"text","text":"ORIGINAL RESULT"}]});
    for (body, expected, text) in [
        (
            json!({"answer":"withdrawn"}),
            "call_not_run",
            "did not run, so it is safe to repeat",
        ),
        (
            json!({"answer":"refused","reason":"future_reason"}),
            "call_not_run",
            "did not run, so it is safe to repeat",
        ),
        (
            json!({"answer":"completed","result_retained":true,"result":retained}),
            "completed",
            "ORIGINAL RESULT",
        ),
        (
            json!({"answer":"completed","result_retained":false,"outcome":"succeeded"}),
            "completed",
            "only the call outcome: succeeded",
        ),
        (
            json!({"answer":"already_started","outcome":"failed"}),
            "completed",
            "only the call outcome: failed",
        ),
        (
            json!({"answer":"unknown_call"}),
            "result_lost",
            "may have run",
        ),
    ] {
        let hosted = hosted().await;
        let call = bash("call_inherited", json!({"command":"touch notes"}));
        let mut original_scope = scope(&hosted);
        original_scope.epoch += 1;
        let record = seed(&hosted, &call, &original_scope);
        let recovered = if expected == "call_not_run" && body["answer"] == "withdrawn" {
            vec![Err(route_error("scope_not_synced")), Ok(body.clone())]
        } else {
            vec![Ok(body.clone())]
        };
        let attempts = recovered.len();
        hosted
            .provider
            .withdraw_replies
            .lock()
            .unwrap()
            .insert("aft".into(), recovered.into());
        let tools = hosted.restarted();
        let answer = wait(&hosted, &tools, &call).await;
        let result = &answer["result"];
        assert!(result.to_string().contains(text), "{body}: {answer}");
        let saved = hosted.record(&record.call_key).unwrap();
        match expected {
            "result_lost" => {
                assert_eq!(saved.state, CallState::Unknown);
                assert_eq!(result["outcome"], "outcome_unknown");
                assert_eq!(result["code"], "result_lost");
            }
            _ => {
                assert_eq!(saved.state, CallState::Done);
                assert_eq!(saved.outcome.as_ref(), Some(result));
                if expected == "completed" {
                    assert_eq!(result["outcome"], "completed");
                } else {
                    assert_eq!(result["outcome"], "provider_error");
                    assert_eq!(result["code"], expected);
                }
            }
        }
        assert!(!saved.stopped_unanswered());
        assert_eq!(saved.dispatches, 1);
        assert_eq!(
            hosted
                .call_on(&hosted.restarted(), ToolOp::Execute, &call)
                .await,
            Ok(answer)
        );
        assert_eq!(hosted.runs("bash"), 0);
        assert_eq!(
            withdraws(&hosted),
            vec![
                json!({"name":"tool.withdraw", "arguments":{
                    "call_key":record.provider_key, "carrier":format!("reserved:{}", crate::MODULE_ID)
                }});
                attempts
            ]
        );
        assert!(hosted
            .provider
            .opened
            .lock()
            .unwrap()
            .iter()
            .any(|(module, bind, scope)| {
                module == "aft" && bind.as_deref() == Some(SESSION) && scope == &original_scope
            }));
    }
}

#[tokio::test(start_paused = true)]
async fn inherited_dispatch_withdraw_without_an_outcome_waits_for_the_late_result() {
    for (label, replies) in [
        (
            "started",
            vec![Ok(json!({"answer":"already_started","outcome":"unknown"}))],
        ),
        ("transient", vec![Err(route_error("module_warming")); 3]),
        ("terminal", vec![Err(route_error("withdraw_not_permitted"))]),
        ("unsupported", vec![Err(route_error("unknown_operation"))]),
        ("unanswered", vec![Err(Outcome::DeadlineExceeded); 3]),
        (
            "unclassified",
            vec![Ok(json!({"answer":"future_answer","detail":42}))],
        ),
        ("malformed", vec![Ok(json!({"answer":"completed"}))]),
    ] {
        let hosted = hosted().await;
        let call = bash("call_inherited", json!({"command":"touch notes"}));
        let record = seed(&hosted, &call, &scope(&hosted));
        let attempts = replies.len();
        hosted
            .provider
            .withdraw_replies
            .lock()
            .unwrap()
            .insert("aft".into(), replies.into());
        let tools = hosted.restarted();
        tokio::time::timeout(Duration::from_secs(8), async {
            while !hosted
                .provider
                .requests
                .lock()
                .unwrap()
                .iter()
                .any(|(module, body)| module == "aft" && body["name"] == "late_results")
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{label}: did not start waiting for late results"));
        assert_eq!(withdraws(&hosted).len(), attempts, "{label}");
        assert_eq!(
            hosted.record(&record.call_key).unwrap().state,
            CallState::Dispatched,
            "{label}"
        );
        hosted.late_result(&record.call_key, "LATE RESULT");
        let answer = wait(&hosted, &tools, &call).await;
        assert_eq!(
            answer["result"]["result"]["content"][0]["text"], "LATE RESULT",
            "{label}"
        );
        let saved = hosted.record(&record.call_key).unwrap();
        assert_eq!(saved.state, CallState::Done, "{label}");
        assert_eq!(saved.outcome.as_ref(), Some(&answer["result"]));
        assert_eq!(saved.dispatches, 1, "{label}");
        assert!(!saved.stopped_unanswered(), "{label}");
        assert_eq!(
            hosted
                .call_on(&hosted.restarted(), ToolOp::Execute, &call)
                .await,
            Ok(answer)
        );
        assert_eq!(hosted.runs("bash"), 0, "{label}");
        assert_eq!(withdraws(&hosted).len(), attempts, "{label}");
    }
}
