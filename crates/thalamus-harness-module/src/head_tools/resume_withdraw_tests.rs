use super::*;
use crate::runner::store::tool_call_records::ToolCallRecord;

fn seed(hosted: &Hosted, call: &Value, scope: &crate::management::SessionScope) -> ToolCallRecord {
    let key = call["call_key"].as_str().unwrap().to_owned();
    let record = ToolCallRecord {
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

async fn wait(hosted: &Hosted, tools: &HeadTools, call: &Value) -> Value {
    tokio::time::timeout(Duration::from_secs(8), async {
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

fn route_error(code: &str) -> Outcome {
    Outcome::ProviderError {
        code: code.into(),
        message: code.into(),
        detail: Value::Null,
    }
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
        ("unanswered", vec![Err(Outcome::DeadlineExceeded)]),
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
