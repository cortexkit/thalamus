use super::*;

/// A run's final text and wake tag are read from the reply as every other read shows it:
/// without the number the model repeated, unless the reply was never shown numbers.
#[test]
fn an_antigravity_reply_is_read_without_the_number_its_model_repeated() {
    let reply = |text: &str| json!({"id": "step-1", "kind": "model", "role": "model", "stepDigest": "d", "parts": [{"text": text}]});
    let numbered = reply("\u{a7}2\u{a7} Later. <wake off/>").to_string();
    let shown = as_messages_show(numbered.clone(), Some(Cleaning::EverySign)).unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&shown).unwrap(),
        reply("Later. <wake off/>")
    );
    assert_eq!(as_messages_show(numbered.clone(), None).unwrap(), numbered);
}

/// An OpenCode 2 tool's display facts come from its stored item: `ran` and
/// `completed` as its times. No call key or schema pin: OpenCode 2 sessions don't
/// declare `call_identity`.
#[test]
fn created_at_is_the_hosts_own_creation_time() {
    let time = json!({"created": 1_000, "completed": 2_000});
    assert_eq!(created_at("opencode2", &json!({}), &time), Some(1_000));
    assert_eq!(created_at("opencode2", &json!({}), &json!({})), None);
    // Pi stamps a message when it's made; its entry is written when it ends.
    let made = json!({"message": {"role": "assistant", "timestamp": 900}});
    assert_eq!(created_at("pi", &made, &time), Some(900));
    assert_eq!(
        created_at("pi", &json!({"message": {}}), &time),
        Some(1_000)
    );
    let entry = json!({"timestamp": "2026-11-04T04:00:00.250Z"});
    assert_eq!(pi_entry_time(&entry), Some(1_793_764_800_250));
}

#[test]
fn completed_at_is_the_hosts_finish_on_finished_assistant_messages() {
    let finished = json!({"completed": 7, "created": 3});
    let unfinished = json!({"created": 3});
    // OpenCode 2: the row's own finish time.
    assert_eq!(
        completed_at("opencode2", &json!({}), "assistant", &finished),
        Some(7)
    );
    assert_eq!(
        completed_at("opencode2", &json!({}), "assistant", &unfinished),
        None
    );
    assert_eq!(
        completed_at("opencode2", &json!({}), "user", &finished),
        None
    );
    // Pi writes an entry when its message ends, so a stopped entry's time is its finish.
    let stopped = json!({"message": {"role": "assistant", "stopReason": "stop"}});
    assert_eq!(
        completed_at("pi", &stopped, "assistant", &unfinished),
        Some(3)
    );
    let open = json!({"message": {"role": "assistant"}});
    assert_eq!(completed_at("pi", &open, "assistant", &unfinished), None);
    assert_eq!(completed_at("pi", &stopped, "user", &unfinished), None);
}

/// The served keys of `message`'s calls in session `ses`, which imported no calls.
fn served_in(message: &Value) -> Vec<(String, Option<super::super::call_identity::Keyed>)> {
    super::super::call_identity::CallKeys::native("ses")
        .of_message(&|_| Ok(None), message)
        .unwrap()
}

/// Pi's tool times come from the module's dispatch and answer records. The call key
/// names the session and reply, but older extensions pinned the schema by call ID alone.
#[test]
fn pi_tool_times_come_from_the_tool_lane() {
    let message = json!({"type":"message","id":"e7","parentId":"e6",
            "timestamp":"2026-11-04T10:35:41.765Z","message":{"role":"assistant","stopReason":"toolUse",
            "content":[{"type":"text","text":"reading"},
                {"type":"toolCall","id":"call_0","name":"read","arguments":{}},
                {"type":"toolCall","id":"call_1","name":"read","arguments":{}}]}});
    let recorded = |keyed: &super::super::call_identity::Keyed| {
        Ok(if keyed.key == "ses/e7/call_0" {
            store::call_times::CallTimes {
                dispatched_at: Some(100),
                answered_at: Some(200),
                refused: None,
            }
        } else {
            Default::default()
        })
    };
    let pin = |keyed: &super::super::call_identity::Keyed, id: &str| {
        Ok(match (keyed.key.as_str(), id) {
            ("ses/e7/call_0", _) => Some("pin-keyed".to_owned()),
            (_, "call_1") => Some("pin-by-id".to_owned()),
            _ => None,
        })
    };
    let times = tool_times("pi", &message, &served_in(&message), &pin, &recorded).unwrap();
    assert_eq!(
        serde_json::to_value(&times).unwrap(),
        json!([
            {"tool_call_id":"call_0","started_at":100,
                "finished_at":200,"call_key":"ses/e7/call_0","schema_pin":"pin-keyed"},
            {"tool_call_id":"call_1",
                "call_key":"ses/e7/call_1","schema_pin":"pin-by-id"}
        ])
    );
    // A reply cut off before Pi ran its calls: no keys, and no answers.
    let mut cut = message.clone();
    cut["message"]["stopReason"] = json!("aborted");
    let times = tool_times("pi", &cut, &served_in(&cut), &pin, &recorded).unwrap();
    assert!(times.iter().all(|time| time.call_key.is_none()
        && time.schema_pin.is_none()
        && time.started_at.is_none()
        && time.finished_at.is_none()));
}

#[test]
fn opencode2_tool_times_come_from_the_stored_tool_item() {
    let message = json!({"type":"assistant","content":[
            {"type":"text","text":"working"},
            {"type":"tool","id":"call_1","name":"read","time":{"created":5,"ran":7,"completed":9},
                "state":{"status":"completed","input":{},"content":[]}},
            {"type":"tool","id":"call_2","name":"bash","time":{"created":11},
                "state":{"status":"running","input":{}}}]});
    let pin =
        |_: &super::super::call_identity::Keyed, _: &str| Ok(Some("tp1:read:abc:1".to_owned()));
    let times = tool_times(
        crate::runner::host::OPENCODE2,
        &message,
        &served_in(&message),
        &pin,
        &|_| unreachable!("OpenCode's times come from its tool item"),
    )
    .unwrap();
    assert_eq!(
        serde_json::to_value(&times).unwrap(),
        json!([
            {"tool_call_id":"call_1","started_at":7,"finished_at":9},
            {"tool_call_id":"call_2"}
        ])
    );
}

/// A call the step limit left unrun, or the plan's gate refused, ended without its
/// provider answering: its tool time says why, so an app doesn't draw it as a tool
/// that ran and failed. A tool's own failure carries no such mark.
#[test]
fn opencode2_calls_no_tool_answered_say_why() {
    let failed = |id: &str, message: &str| {
        json!({"type":"tool","id":id,"name":"bash","time":{"created":1,"ran":2,"completed":3},
                "state":{"status":"error","input":{},"error":{"type":"unknown","message":message}}})
    };
    let message = json!({"type":"assistant","content":[
            failed("call_limit", crate::runner::store::entry_codec::NOT_EXECUTED_AT_STEP_LIMIT),
            failed("call_gate", crate::runner::store::entry_codec::TOOL_NOT_SELECTED),
            failed("call_own", "exit status 1")]});
    let times = tool_times(
        crate::runner::host::OPENCODE2,
        &message,
        &served_in(&message),
        &|_, _| Ok(None),
        &|_| unreachable!("OpenCode's times come from its tool item"),
    )
    .unwrap();
    let unanswered: Vec<Value> = serde_json::to_value(&times)
        .unwrap()
        .as_array()
        .unwrap()
        .iter()
        .map(|time| time["unanswered"].clone())
        .collect();
    assert_eq!(
        unanswered,
        vec![json!("not_executed"), json!("denied"), Value::Null]
    );
}

/// OpenCode 2 marks an interrupted step `{type: "aborted"}`: its run ends
/// `interrupted`, or `cancelled` when a caller asked to stop it, never `error`.
#[test]
fn an_aborted_opencode2_step_ends_its_run_as_an_abort() {
    let row = json!({"id":"msg_answer","type":"assistant","time":{"created":1,"completed":2},
            "error":{"type":"aborted","message":"Step interrupted"},"content":[]});
    let rows = parse_rows(vec![RawValue::from_string(row.to_string()).unwrap()]);
    let rows: Vec<&Row> = rows.iter().collect();
    assert_eq!(
        outcome(&rows, false, None),
        Some(("interrupted".into(), None))
    );
    assert_eq!(outcome(&rows, true, None), Some(("cancelled".into(), None)));
    let failed = json!({"id":"msg_answer","type":"assistant","time":{"created":1,"completed":2},
            "error":{"type":"provider","message":"overloaded"},"content":[]});
    let rows = parse_rows(vec![RawValue::from_string(failed.to_string()).unwrap()]);
    let (state, error) = outcome(&rows.iter().collect::<Vec<_>>(), false, None).unwrap();
    assert_eq!(state, "error");
    assert!(error.is_some());
}

/// An OpenCode 2 error reaches a run's error with the class readers decide a retry on,
/// the contract's provider code where it names one, the provider's message, HTTP
/// status and requested wait, and OpenCode's own type as the finer diagnostic; an
/// OpenCode Go limit also names its window when Console's body does.
#[test]
fn opencode2_errors_get_their_retry_class_and_contract_code() {
    let failed = |error: Value| {
        let row = json!({"id":"msg_answer","type":"assistant",
                "time":{"created":1,"completed":2},"error":error,"content":[]});
        let rows = parse_rows(vec![RawValue::from_string(row.to_string()).unwrap()]);
        let (state, error) = outcome(&rows.iter().collect::<Vec<_>>(), false, None).unwrap();
        assert_eq!(state, "error");
        error.unwrap()
    };
    let limited = failed(json!({"type":"provider.rate-limit","message":"slow down",
            "status":429,"retryAfterMs":2500}));
    assert_eq!(limited.class, "transient");
    assert_eq!(limited.provider_code, "provider.rate-limit");
    assert_eq!(limited.message, "slow down");
    assert_eq!(limited.status, Some(429));
    assert_eq!(limited.retry_after_secs, Some(2.5));
    let auth = failed(json!({"type":"provider.auth","message":"sign in"}));
    assert_eq!(auth.class, "auth_required");
    let limit = failed(json!({"type":"provider.go-limit","message":"Go limit"}));
    assert_eq!(limit.class, "provider_unavailable");
    assert_eq!(limit.provider_code, "account_limit_exhausted");
    assert_eq!(
        limit.provider_detail_code.as_deref(),
        Some("provider.go-limit")
    );
    assert_eq!(limit.limit_window, None, "no body names no window");
    // OpenCode Console's Go refusal names its limit; OpenCode 2 keeps the body.
    let go = |name: &str| {
        let body = json!({"type":"error","error":{"type":"GoUsageLimitError",
                "message":"Subscription quota exceeded. You can continue using free models."},
                "metadata":{"workspace":"wrk_fixture","limitName":name}});
        failed(
            json!({"type":"provider.go-limit","message":"Go limit","status":429,
                "response":{"body":body.to_string()}}),
        )
        .limit_window
    };
    assert_eq!(go("5 hour").as_deref(), Some("five_hour"));
    assert_eq!(go("weekly").as_deref(), Some("seven_day"));
    assert_eq!(go("monthly").as_deref(), Some("monthly"));
    assert_eq!(go("daily"), None, "a name Console doesn't use");
    // Only an account limit carries a window, whatever its body says.
    let rate = failed(
        json!({"type":"provider.rate-limit","message":"slow","status":429,
            "response":{"body":json!({"error":{"type":"GoUsageLimitError"},
                "metadata":{"limitName":"weekly"}}).to_string()}}),
    );
    assert_eq!(rate.limit_window, None);
    let quota = failed(json!({"type":"provider.quota","message":"credit spent"}));
    assert_eq!(quota.class, "permanent");
    assert_eq!(quota.provider_code, "billing_exhausted");
    assert_eq!(quota.resets_at_ms, None);
    assert_eq!(quota.limit_window, None);
    let filtered = failed(json!({"type":"provider.content-filter","message":"blocked"}));
    assert_eq!(filtered.class, "permanent");
    assert_eq!(filtered.provider_code, "content_filter");
    let refused = failed(json!({"type":"provider.invalid-request","message":"bad","status":400}));
    assert_eq!(refused.class, "permanent");
    assert_eq!(refused.provider_code, "provider.invalid-request");
    assert_eq!(refused.provider_detail_code, None);
    // A type this build doesn't know keeps the host's class and its own name.
    let newer = failed(json!({"type":"provider.something-new","message":"new"}));
    assert_eq!(newer.class, "provider");
    assert_eq!(newer.provider_code, "provider.something-new");
}

#[test]
fn opencode2_chatgpt_usage_limit_is_not_spent_credit() {
    let mut captured = recorded_chatgpt_usage_limit();
    for kind in ["provider.quota", "provider.rate-limit"] {
        captured["type"] = json!(kind);
        let error = host_error(&opencode2_error(&captured));
        assert_eq!(error.provider_code, "account_limit_exhausted", "{kind}");
        assert_eq!(error.class, "provider_unavailable");
        assert_eq!(error.resets_at_ms, Some(1_797_653_100_000));
        assert_eq!(error.limit_window.as_deref(), Some("seven_day"));
        assert_eq!(error.status, Some(429));
        assert_eq!(error.retry_after_secs, None);
    }
}

#[test]
fn pi_chatgpt_usage_limit_uses_the_body_reset_and_known_window() {
    let captured = recorded_chatgpt_usage_limit();
    let body = captured["response"]["body"].as_str().unwrap();
    let mut body: Value = serde_json::from_str(body).unwrap();
    for (minutes, reset, want_window, want_reset) in [
        (
            10080,
            json!(1_797_653_100),
            Some("seven_day"),
            Some(1_797_653_100_000),
        ),
        (
            300,
            json!(1_797_653_100),
            Some("five_hour"),
            Some(1_797_653_100_000),
        ),
        (1440, json!(u64::MAX), None, None),
    ] {
        body["error"]["limit_window_minutes"] = json!(minutes);
        body["error"]["resets_at"] = reset;
        let error = host_error(&pi_error(&format!("OpenAI API error (429): {body}")).unwrap());
        assert_eq!(error.provider_code, "account_limit_exhausted");
        assert_eq!(error.class, "provider_unavailable");
        assert_eq!(error.resets_at_ms, want_reset);
        assert_eq!(error.limit_window.as_deref(), want_window);
        assert_eq!(error.status, Some(429));
    }
}

#[test]
fn provider_safety_refusal_words_in_an_answer_do_not_fail_the_run() {
    let text = "Claude refused this request (stop_reason: refusal, category: bio).";
    for row in [
        json!({"id":"msg_answer","type":"assistant","time":{"created":1,"completed":2},
                "content":[{"type":"text","text":text}],"finish":"stop"}),
        json!({"id":"pi-answer","type":"message","timestamp":"2026-11-04T10:15:41.765Z",
                "message":{"role":"assistant","content":[{"type":"text","text":text}],
                    "timestamp":1_793_787_339_000u64,"stopReason":"stop"}}),
    ] {
        let answer = answer(&row, "latest-user");
        assert_eq!(
            outcome(&[&answer], false, Some("latest-user")),
            Some(("completed".into(), None)),
            "{row}"
        );
    }
}

#[test]
fn provider_safety_refusal_is_permanent_without_losing_provider_diagnostics() {
    let bio = "Claude refused this request (stop_reason: refusal, category: bio).";
    let pi = pi_host_error(bio).unwrap();
    assert_eq!(
        (pi.class.as_str(), pi.provider_code.as_str()),
        ("permanent", "content_filter")
    );
    assert_eq!(pi.message, bio);
    assert_eq!(pi.provider_detail_code.as_deref(), Some("ProviderError"));

    let body = r#"{"error":{"type":"invalid_request_error","code":"content_filter","message":"This request was filtered."}}"#;
    let message = format!("OpenAI API error (400): {body}");
    let pi = pi_host_error(&message).unwrap();
    assert_eq!(
        (pi.class.as_str(), pi.provider_code.as_str()),
        ("permanent", "content_filter")
    );
    assert_eq!(pi.message, message);
    assert_eq!(pi.status, Some(400));
    assert_eq!(
        pi.provider_detail_code.as_deref(),
        Some("invalid_request_error")
    );

    for (name, status, code) in [
        ("provider.auth", 401, "provider.auth"),
        ("provider.quota", 429, "billing_exhausted"),
        ("tool.execution", 400, "tool.execution"),
    ] {
        let error = host_error(&json!({"name":name, "data":{
            "status":status,"message":bio,"response_body":body
        }}));
        assert_eq!(error.provider_code, code, "{name}: {error:?}");
    }
    let length = host_error(&json!({"name":"provider.invalid-request", "data":{
        "status":400,"message":"prompt is too long: 213456 tokens > 200000 maximum","response_body":body
    }}));
    assert_eq!(length.provider_code, "context_overflow");
}

/// A model provider's length refusal ends the run `permanent` / `context_overflow`
/// (llm-runner §6, §12.2) with the provider's message as it is and the host's own code
/// as the finer one: on OpenCode 2 from its stored error's message or, when the message
/// doesn't say, its raw response body; on Pi from its journal's `errorMessage`.
#[test]
fn a_providers_length_refusal_ends_context_overflow_on_opencode2_and_pi() {
    use cortexkit_role_llm_runner::errors::provider_codes::CONTEXT_OVERFLOW;
    let anthropic = r#"{"type":"error","error":{"type":"invalid_request_error","message":"prompt is too long: 213456 tokens > 200000 maximum"}}"#;
    let openai_message = "This model's maximum context length is 128000 tokens. However, your messages resulted in 140123 tokens. Please reduce the length of the messages.";
    let openai = format!(
        r#"{{"error":{{"message":"{openai_message}","type":"invalid_request_error","param":"messages","code":"context_length_exceeded"}}}}"#
    );
    let opencode2 = |message: &str, body: &str| {
        let row = json!({"id":"msg_answer","type":"assistant",
                "time":{"created":1,"completed":2},"content":[],"finish":"error",
                "error":{"type":"provider.invalid-request","message":message,"status":400,
                    "response":{"body":body}}});
        let rows = parse_rows(vec![RawValue::from_string(row.to_string()).unwrap()]);
        let (state, error) = outcome(&rows.iter().collect::<Vec<_>>(), false, None).unwrap();
        assert_eq!(state, "error");
        error.unwrap()
    };
    for (message, body) in [
        (
            "prompt is too long: 213456 tokens > 200000 maximum",
            anthropic,
        ),
        (openai_message, openai.as_str()),
        // The message alone doesn't say; the body does.
        ("Bad Request", anthropic),
    ] {
        let error = opencode2(message, body);
        assert_eq!(error.class, "permanent", "{message}");
        assert_eq!(error.provider_code, CONTEXT_OVERFLOW, "{message}");
        assert_eq!(error.message, message);
        assert_eq!(
            error.provider_detail_code.as_deref(),
            Some("provider.invalid-request")
        );
        assert_eq!(error.status, Some(400));
    }
    // Another 400 stays what it was.
    let other = opencode2(
        "messages: text content blocks must be non-empty",
        r#"{"type":"error","error":{"type":"invalid_request_error","message":"messages: text content blocks must be non-empty"}}"#,
    );
    assert_eq!(other.provider_code, "provider.invalid-request");
    assert_eq!(other.provider_detail_code, None);

    // Pi's journal entry, as `pi_row` reads it.
    for message in [
        format!("400 {anthropic}"),
        format!(
            r#"400: {{"message":"{openai_message}","type":"invalid_request_error","param":"messages","code":"context_length_exceeded"}}"#
        ),
    ] {
        let error = host_error(&json!({"name": "ProviderError", "data": {"message": message}}));
        assert_eq!(error.class, "permanent", "{message}");
        assert_eq!(error.provider_code, CONTEXT_OVERFLOW, "{message}");
        assert_eq!(error.message, message);
        assert_eq!(error.provider_detail_code.as_deref(), Some("ProviderError"));
    }
    let limited = host_error(&json!({"name": "ProviderError",
            "data": {"message": "429 {\"type\":\"error\",\"error\":{\"type\":\"rate_limit_error\",\"message\":\"Number of request tokens has exceeded your per-minute rate limit\"}}"}}));
    assert_eq!(limited.class, "provider");
    assert_eq!(limited.provider_code, "ProviderError");
}

/// The two runner errors an auth plugin may name in the body of a provider response it
/// returns instead of sending the request, as the plugin owners write them.
const SELECTION_REFUSED_BODY: &str = r#"{"type":"error","error":{"type":"cortexkit.runner_error","provider_code":"account_selection_refused","message":"No routed account came free within this plugin's wait; send the work again later."}}"#;
const SIGN_IN_BODY: &str = r#"{"type":"error","error":{"type":"cortexkit.runner_error","provider_code":"auth_required","message":"The account needs a new sign-in before this request can be sent."}}"#;

/// An OpenCode 2 turn that failed on a provider response with `body`, the way the
/// response reaches the runner: OpenCode 2's typed error with the body beside it.
fn opencode2_failed_on(body: &str, message: &str) -> RunError {
    let row = json!({"id":"msg_answer","type":"assistant",
            "time":{"created":1,"completed":2},"content":[],"finish":"error",
            "error":{"type":"provider.invalid-request","message":message,"status":400,
                "response":{"body":body}}});
    let rows = parse_rows(vec![RawValue::from_string(row.to_string()).unwrap()]);
    let (state, error) = outcome(&rows.iter().collect::<Vec<_>>(), false, None).unwrap();
    assert_eq!(state, "error");
    error.unwrap()
}

/// A Pi turn that failed on the same response, as pi-ai writes its status and body
/// into the journal's `errorMessage`, the only place Pi keeps a response body.
fn pi_failed_on(body: &str) -> RunError {
    let row = json!({"type":"message","id":"pi-error",
            "timestamp":"2026-11-04T10:15:41.765Z",
            "message":{"role":"assistant","content":[],"timestamp":1_793_787_339_000u64,
                "stopReason":"error","errorMessage":format!("400: {body}")}});
    let rows = parse_rows(vec![RawValue::from_string(row.to_string()).unwrap()]);
    let (state, error) = outcome(&rows.iter().collect::<Vec<_>>(), false, None).unwrap();
    assert_eq!(state, "error");
    error.unwrap()
}

/// An auth plugin's runner error in a response body is the run's error, on OpenCode 2
/// and Pi alike: its code, the contract's class for that code and the plugin's own
/// words, and nothing else of the response. Its ending waits as the contract says: an
/// account wait for the caller after a selection refused, a sign-in for the person.
#[test]
fn a_plugins_runner_error_in_the_response_body_is_the_runs_error() {
    use cortexkit_role_llm_runner::awaits::{AwaitAction, AwaitParty};
    use cortexkit_role_llm_runner::errors::{ending_awaits, is_account_wait};
    let refused = json!({"class": "transient",
            "message": "No routed account came free within this plugin's wait; send the work again later.",
            "provider_code": "account_selection_refused"});
    let sign_in = json!({"class": "auth_required",
            "message": "The account needs a new sign-in before this request can be sent.",
            "provider_code": "auth_required"});
    for (body, expected) in [(SELECTION_REFUSED_BODY, &refused), (SIGN_IN_BODY, &sign_in)] {
        for error in [opencode2_failed_on(body, "Bad Request"), pi_failed_on(body)] {
            assert_eq!(&serde_json::to_value(&error).unwrap(), expected, "{body}");
        }
    }
    let waits = ending_awaits(&opencode2_failed_on(SELECTION_REFUSED_BODY, "x"), 1_000);
    assert_eq!(waits.party, AwaitParty::Caller);
    assert!(is_account_wait("account_selection_refused"));
    assert!(waits.person.is_none());
    let waits = ending_awaits(&opencode2_failed_on(SIGN_IN_BODY, "x"), 1_000);
    assert_eq!(waits.party, AwaitParty::Person);
    assert_eq!(
        waits.person.map(|person| person.action),
        Some(AwaitAction::SignIn)
    );
    // Without a message of the plugin's own, the host's stands.
    let bare = opencode2_failed_on(
        r#"{"type":"error","error":{"type":"cortexkit.runner_error","provider_code":"auth_required"}}"#,
        "Bad Request",
    );
    assert_eq!(
        (bare.provider_code.as_str(), bare.message.as_str()),
        ("auth_required", "Bad Request")
    );
}

/// Only exactly that `error.type` with one of the two codes names a runner error.
/// Anything else in a body keeps the host's ordinary error mapping (OpenCode 2
/// `provider.invalid-request`, Pi `ProviderError`), and a length refusal still wins.
#[test]
fn a_body_that_isnt_a_plugins_runner_error_changes_nothing() {
    use cortexkit_role_llm_runner::errors::provider_codes::CONTEXT_OVERFLOW;
    for body in [
        r#"{"type":"error","error":{"type":"cortexkit.runner_error","provider_code":"account_selection_final","message":"m"}}"#,
        r#"{"type":"error","error":{"type":"cortexkit.runner_error","provider_code":"concurrency_full","message":"m"}}"#,
        r#"{"type":"error","error":{"type":"cortexkit.runner_error ","provider_code":"auth_required","message":"m"}}"#,
        r#"{"type":"error","error":{"type":"invalid_request_error","provider_code":"auth_required","message":"m"}}"#,
        r#"{"type":"cortexkit.runner_error","provider_code":"auth_required","message":"m"}"#,
        r#"not json {"type":"cortexkit.runner_error","provider_code":"auth_required"}"#,
    ] {
        let error = opencode2_failed_on(body, "Bad Request");
        assert_eq!(error.provider_code, "provider.invalid-request", "{body}");
        assert_eq!(error.class, "permanent", "{body}");
        let error = pi_failed_on(body);
        assert_eq!(
            error.provider_code,
            cortexkit_role_llm_runner::errors::provider_codes::PROVIDER_ERROR,
            "{body}"
        );
    }
    // A length refusal in the message wins over a runner error in the body.
    let error = opencode2_failed_on(
        SIGN_IN_BODY,
        "prompt is too long: 213456 tokens > 200000 maximum",
    );
    assert_eq!(error.provider_code, CONTEXT_OVERFLOW);
}

/// An OpenCode 2 turn whose plugin hook threw `message`: OpenCode 2's session error
/// for it is the thrown message under `error_type`, with no status and no body.
fn opencode2_threw(error_type: &str, message: &str) -> RunError {
    let row = json!({"id":"msg_answer","type":"assistant",
            "time":{"created":1,"completed":2},"content":[],"finish":"error",
            "error":{"type":error_type,"message":message}});
    let rows = parse_rows(vec![RawValue::from_string(row.to_string()).unwrap()]);
    let (state, error) = outcome(&rows.iter().collect::<Vec<_>>(), false, None).unwrap();
    assert_eq!(state, "error");
    error.unwrap()
}

/// Each whole message an auth plugin throws to name the run's error maps to its code,
/// with the contract's class and ending; the same text with anything added or removed,
/// or under any other error type, is read as before.
#[test]
fn a_plugins_thrown_runner_error_maps_only_as_the_whole_message_under_its_type() {
    use cortexkit_role_llm_runner::awaits::{AwaitAction, AwaitParty};
    use cortexkit_role_llm_runner::errors::ending_awaits;
    let wait_ended = "No account is available yet. The wait for an account ended; send the message again to keep waiting.";
    let sign_in = "The account for this agent needs a new sign-in. Sign in again, then send the message again.";
    let refused = opencode2_threw("unknown", wait_ended);
    assert_eq!(
        serde_json::to_value(&refused).unwrap(),
        json!({"class": "transient", "message": wait_ended,
                "provider_code": "account_selection_refused"})
    );
    assert_eq!(ending_awaits(&refused, 1_000).party, AwaitParty::Caller);
    let signed_out = opencode2_threw("unknown", sign_in);
    assert_eq!(
        serde_json::to_value(&signed_out).unwrap(),
        json!({"class": "auth_required", "message": sign_in, "provider_code": "auth_required"})
    );
    let ending = ending_awaits(&signed_out, 1_000);
    assert_eq!(ending.party, AwaitParty::Person);
    assert_eq!(
        ending.person.map(|person| person.action),
        Some(AwaitAction::SignIn)
    );
    for text in [wait_ended, sign_in] {
        for changed in [
            format!("Error: {text}"),
            format!("{text} "),
            text[..text.len() - 1].to_owned(),
            text[1..].to_owned(),
            text.to_lowercase(),
        ] {
            let error = opencode2_threw("unknown", &changed);
            assert_eq!(error.provider_code, "unknown", "{changed}");
            assert_eq!(error.class, "permanent", "{changed}");
        }
        for other in [
            "provider.unknown",
            "provider.invalid-request",
            "provider.auth",
        ] {
            let error = opencode2_threw(other, text);
            assert_eq!(error.provider_code, other, "{other}");
        }
        // Pi's errors have a type of their own; the text there means nothing either.
        let pi = host_error(&json!({"name": "ProviderError", "data": {"message": text}}));
        assert_eq!(pi.provider_code, "ProviderError");
    }
}

/// Pi 1.6.0 serializes the provider's HTTP status and body into `errorMessage`.
/// Those two exact envelope forms carry the same status evidence Claude Code keeps in
/// structured result fields; the body's type remains the finer provider diagnostic.
#[test]
fn pi_errors_use_the_status_and_type_pi_ai_recorded() {
    let failed = |message: &str| {
        let row = json!({"type":"message","id":"pi-error",
                "timestamp":"2026-11-04T10:15:41.765Z",
                "message":{"role":"assistant","content":[],"timestamp":1_793_787_339_000u64,
                    "stopReason":"error","errorMessage":message}});
        let rows = parse_rows(vec![RawValue::from_string(row.to_string()).unwrap()]);
        let (state, error) = outcome(&rows.iter().collect::<Vec<_>>(), false, None).unwrap();
        assert_eq!(state, "error");
        error.unwrap()
    };
    let limited = failed(
        r#"429: {"type":"error","error":{"type":"rate_limit_error","message":"slow down"}}"#,
    );
    assert_eq!(limited.class, "transient");
    assert_eq!(
        limited.provider_code,
        cortexkit_role_llm_runner::errors::provider_codes::PROVIDER_ERROR
    );
    assert_eq!(limited.status, Some(429));
    assert_eq!(
        limited.provider_detail_code.as_deref(),
        Some("rate_limit_error")
    );

    let unavailable = failed(
        r#"OpenAI API error (503): {"message":"upstream unavailable","type":"server_error","code":"upstream_unavailable"}"#,
    );
    assert_eq!(unavailable.class, "transient");
    assert_eq!(
        unavailable.provider_code,
        cortexkit_role_llm_runner::errors::provider_codes::PROVIDER_ERROR
    );
    assert_eq!(unavailable.status, Some(503));
    assert_eq!(
        unavailable.provider_detail_code.as_deref(),
        Some("server_error")
    );

    for error in [&limited, &unavailable] {
        assert!(
            cortexkit_role_llm_runner::errors::provider_codes::CODES
                .contains(&error.provider_code.as_str()),
            "unnamed provider code: {error:?}"
        );
    }
    let no_detail = provider_status_error(503, "unavailable".into(), None, None);
    assert_eq!(
        no_detail.provider_code,
        cortexkit_role_llm_runner::errors::provider_codes::PROVIDER_ERROR
    );
    assert_eq!(no_detail.provider_detail_code, None);
    assert!(cortexkit_role_llm_runner::errors::provider_codes::CODES
        .contains(&no_detail.provider_code.as_str()));

    let retry = failed("Server requested 7s retry delay (max: 60s). 429: too many requests");
    assert_eq!(retry.class, "provider");
    assert_eq!(retry.provider_code, "ProviderError");
    assert_eq!(retry.retry_after_secs, Some(7.0));
    assert_eq!(retry.status, None);

    // A status-looking number anywhere else is provider prose, not an envelope.
    let unknown = failed("the gateway mentioned 429 but supplied no response envelope");
    assert_eq!(unknown.class, "provider");
    assert_eq!(unknown.provider_code, "ProviderError");
    assert_eq!(unknown.status, None);
}

/// An OpenCode 2 row as `parse_rows` reads it, answering user row `parent` (the caller
/// that knows the run's newest user row sets that, as an OpenCode 2 row names none).
fn answer(value: &Value, parent: &str) -> Row {
    let mut rows = parse_rows(vec![RawValue::from_string(value.to_string()).unwrap()]);
    let mut row = rows.remove(0);
    row.parent = Some(parent.to_owned());
    row
}

#[test]
fn stop_and_length_finish_only_without_a_local_tool_continuation() {
    for finish in ["stop", "length"] {
        for provider_executed in [false, true] {
            let row = json!({"id":"finished-tool","type":"assistant","finish":finish,
                    "time":{"created":1,"completed":2},
                    "content":[{"type":"tool","id":"tool","name":"read","executed":provider_executed,
                        "state":{"status":"completed","input":{},"content":[]}}]});
            let row = answer(&row, "latest-user");
            let expected = provider_executed.then(|| "completed".to_owned());
            assert_eq!(
                outcome(&[&row], false, Some("latest-user")).map(|(state, _)| state),
                expected,
                "{finish}, provider executed: {provider_executed}"
            );
        }
    }
}

#[test]
fn loop_finish_matches_the_pinned_opencode_break_conditions() {
    let mut value = json!({"id":"answer","type":"assistant","finish":"stop",
            "time":{"created":1,"completed":2},"content":[]});
    let finishes = |value: &Value, latest| loop_finished(&answer(value, "user"), latest);
    for (finish, expected) in [
        (json!("stop"), true),
        (json!("length"), true),
        (json!("other"), true),
        (json!("tool-calls"), false),
        (json!("unknown"), false),
        (Value::Null, false),
        (json!(""), false),
    ] {
        value["finish"] = finish;
        assert_eq!(finishes(&value, Some("user")), expected, "{value}");
    }
    value["finish"] = json!("stop");
    assert!(!finishes(&value, Some("newer-user")));
    assert!(!finishes(&value, None));
    value["content"] = json!([{"type":"tool","id":"call","name":"read",
            "state":{"status":"completed","input":{},"content":[]}}]);
    assert!(
        !finishes(&value, Some("user")),
        "a call the host runs needs another step"
    );
    value["content"][0]["executed"] = json!(true);
    assert!(
        finishes(&value, Some("user")),
        "a call the provider ran needs no further step"
    );
}
