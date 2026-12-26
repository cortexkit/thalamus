use super::*;
use crate::native_tools::Outcome;
use crate::runner::store::tool_call_records::ToolCallRecord;
use serde_json::json;
use serde_json::Value;
use std::sync::Arc;
use std::time::Duration;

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
        args_digest: crate::head_tools::durable::args_digest(&call["args"]),
        args: None,
        execution_mode: Some("mutating".into()),
        scope: serde_json::to_string(scope).unwrap(),
        deadline_at: crate::now().0 + 2_000_000,
        state: CallState::Dispatched,
        outcome: None,
        provider_key: key,
        dispatches: 1,
        withdrawal: None,
        pre_tool: None,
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

async fn assert_inherited_dispatch_stays_fenced(hosted: &Hosted, record: &ToolCallRecord) {
    let _tools = hosted.restarted();
    tokio::time::sleep(Duration::from_secs(8)).await;
    assert!(withdraws(hosted).is_empty());
    assert!(!hosted
        .provider
        .requests
        .lock()
        .unwrap()
        .iter()
        .any(|(provider, body)| { provider == "aft" && body["name"] == "late_results" }));
    assert_eq!(hosted.runs("bash"), 0);
    let saved = hosted.record(&record.call_key).unwrap();
    assert_eq!(saved.state, CallState::Dispatched);
    assert_eq!(saved.dispatches, 1);
    assert_eq!(saved.provider_key, record.provider_key);
    assert_eq!(saved.outcome, None);
    assert_eq!(saved.withdrawal, None);
}

#[tokio::test(start_paused = true)]
async fn inherited_dispatch_does_not_read_or_log_a_withdrawal_reply() {
    let hosted = hosted().await;
    let call = bash("call_inherited", json!({"command":"touch notes"}));
    let record = seed(&hosted, &call, &scope(&hosted));
    hosted.provider.withdraw_replies.lock().unwrap().insert(
        "aft".into(),
        [Ok(json!({"answer":"WITHDRAWAL_REPLY_SECRET"}))].into(),
    );
    let log = crate::native_tools::test_log::Log::default();
    let _capture = log.enter();
    assert_inherited_dispatch_stays_fenced(&hosted, &record).await;
    assert!(log
        .events("an inherited call's withdrawal returned an unreadable answer")
        .is_empty());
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
    hosted.bash_answers(json!({"content": [{"type": "text", "text": "Waiting."}], "held": {"reason": "awaiting_consent"}}));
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
    assert_eq!(execute, json!({"pending": true, "held": true}));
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
async fn inherited_dispatch_is_not_withdrawn_even_if_the_provider_could_settle_it() {
    let hosted = hosted().await;
    let call = bash("call_inherited", json!({"command":"touch notes"}));
    let mut original_scope = scope(&hosted);
    original_scope.epoch += 1;
    let record = seed(&hosted, &call, &original_scope);
    let retained = json!({"content":[{"type":"text","text":"ORIGINAL RESULT"}]});
    hosted.provider.withdraw_replies.lock().unwrap().insert(
        "aft".into(),
        [Ok(
            json!({"answer":"completed","result_retained":true,"result":retained}),
        )]
        .into(),
    );
    assert_inherited_dispatch_stays_fenced(&hosted, &record).await;
    assert!(!hosted
        .provider
        .opened
        .lock()
        .unwrap()
        .iter()
        .any(|(module, _, opened_scope)| { module == "aft" && opened_scope == &original_scope }));
}

#[tokio::test(start_paused = true)]
async fn inherited_dispatch_does_not_collect_a_late_result_before_custody_is_known() {
    let hosted = hosted().await;
    let call = bash("call_inherited", json!({"command":"touch notes"}));
    let record = seed(&hosted, &call, &scope(&hosted));
    hosted.late_result(&record.call_key, "LATE RESULT");
    assert_inherited_dispatch_stays_fenced(&hosted, &record).await;
}

/// With no late-results declaration, the kept host still uses withdrawal to learn
/// whether its inherited call ran.
#[tokio::test(start_paused = true)]
async fn a_host_asking_again_for_an_inherited_dispatch_without_a_feed_has_it_withdrawn() {
    let hosted = hosted().await;
    let call = bash("call_asked_again", json!({"command":"touch notes"}));
    let record = seed(&hosted, &call, &scope(&hosted));
    hosted
        .provider
        .withdraw_replies
        .lock()
        .unwrap()
        .insert("aft".into(), [Ok(json!({"answer":"withdrawn"}))].into());
    let tools = hosted.restarted();
    // Nothing is taken up before the host asks.
    tokio::time::sleep(Duration::from_secs(8)).await;
    assert!(withdraws(&hosted).is_empty());
    let answer = wait(&hosted, &tools, &call).await;
    assert_eq!(answer["result"]["code"], "call_not_run", "{answer}");
    assert_eq!(
        withdraws(&hosted),
        vec![json!({"name":"tool.withdraw", "arguments": {
            "call_key":record.provider_key, "carrier":format!("reserved:{}", crate::MODULE_ID)
        }})]
    );
    assert_eq!(hosted.runs("bash"), 0);
    let saved = hosted.record(&record.call_key).unwrap();
    assert_eq!(saved.state, CallState::Done);
    assert_eq!(saved.outcome.as_ref(), Some(&answer["result"]));
}

/// The provider is still starting when the kept host asks for its call again. A withdrawal
/// would end a call that is still running there.
#[tokio::test(start_paused = true)]
async fn an_inherited_call_waits_for_a_provider_that_cannot_be_asked_yet() {
    let hosted = hosted().await;
    let call = bash("call_asked_again", json!({"command":"touch notes"}));
    let record = seed(&hosted, &call, &scope(&hosted));
    let provider = &hosted.provider;
    provider.late_results.lock().unwrap().insert("aft".into());
    provider
        .full_catalog_down
        .lock()
        .unwrap()
        .insert("aft".into());
    let tools = hosted.restarted();
    let first = hosted.call_on(&tools, ToolOp::Wait, &call).await.unwrap();
    assert_eq!(first["pending"], true, "{first}");
    tokio::time::sleep(Duration::from_secs(60)).await;
    assert!(withdraws(&hosted).is_empty());

    provider.full_catalog_down.lock().unwrap().clear();
    hosted.late_result(&record.call_key, "LATE RESULT");
    let answer = wait_within(&hosted, &tools, &call, Duration::from_secs(60)).await;
    assert!(answer.to_string().contains("LATE RESULT"), "{answer}");
    assert!(withdraws(&hosted).is_empty());
}
