use crate::runner::fork::pi::{is_fork_session, message_reply, payer_row};
use crate::runner::fork::AskRecord;
use crate::runner::fork::Flight;
use crate::runner::fork::ForkRecord;
use crate::runner::fork::ForkReply;
use crate::runner::fork::{decide_reply, ReplyFinish};
use cortexkit_role_llm_runner::fork_answer::ForkFinish;
use cortexkit_role_llm_runner::usage::RunUsage;
use serde_json::json;
use serde_json::Value;

fn message(stop: &str, content: Value) -> Value {
    json!({"role": "assistant", "content": content, "stopReason": stop,
        "provider": "anthropic", "model": "claude-opus-4-5", "responseId": "msg_fork",
        "usage": {"input": 40, "output": 12, "cacheRead": 3000, "cacheWrite": 25, "totalTokens": 3077}})
}

/// `stop` answers the text, `length` is cut at the output limit, and the answer's usage is
/// the ask's, on the model that served it.
#[test]
fn a_finished_message_answers_its_text() {
    let reply = message_reply(
        &message(
            "stop",
            json!([{"type": "thinking", "thinking": "hm"}, {"type": "text", "text": "The "},
                {"type": "text", "text": "answer."}]),
        ),
        "anthropic",
        "claude-opus-4-5",
    );
    assert_eq!(reply.text, "The answer.");
    assert_eq!(reply.finish, ReplyFinish::EndTurn);
    assert_eq!(reply.usage.input_tokens, Some(40));
    assert_eq!(reply.usage.cached_input_tokens, Some(3000));
    assert_eq!(reply.usage.output_tokens, Some(12));
    assert_eq!(reply.usage.steps, 1);
    let cut = message_reply(
        &message("length", json!([{"type": "text", "text": "one two"}])),
        "anthropic",
        "claude-opus-4-5",
    );
    assert_eq!(cut.finish, ReplyFinish::MaxTokens);
}

/// A tool call answers the text before the first call; `toolUse` with no call item asks
/// for a tool too.
#[test]
fn a_tool_call_answers_the_text_before_it() {
    let reply = message_reply(
        &message(
            "toolUse",
            json!([{"type": "text", "text": "before"},
                {"type": "toolCall", "id": "call_1", "name": "board", "arguments": {}},
                {"type": "text", "text": "after"}]),
        ),
        "anthropic",
        "claude-opus-4-5",
    );
    assert_eq!(reply.text, "before");
    assert_eq!(reply.finish, ReplyFinish::ToolCall);
    let decided = decide_reply("ask_1", reply);
    assert_eq!(decided.reply.finish, ForkFinish::ToolCallRefused);
    assert!(decided.ends);
    assert_eq!(decided.kept, vec!["ask_1".to_owned()]);
    let named = message_reply(
        &message("toolUse", json!([{"type": "text", "text": "all"}])),
        "anthropic",
        "claude-opus-4-5",
    );
    assert_eq!(named.finish, ReplyFinish::ToolCall);
    assert_eq!(named.text, "all");
}

/// `error` and `aborted` fail with no text, keeping the usage they reported; an all-zero
/// reading is Pi's way of saying none was reported.
#[test]
fn a_failed_message_answers_model_error() {
    for stop in ["error", "aborted", "something_new"] {
        let reply = message_reply(
            &message(stop, json!([{"type": "text", "text": "partial"}])),
            "anthropic",
            "claude-opus-4-5",
        );
        assert_eq!(reply.finish, ReplyFinish::ModelError, "{stop}");
        assert_eq!(reply.text, "");
        assert_eq!(reply.usage.input_tokens, Some(40));
        let decided = decide_reply("ask_1", reply);
        assert!(decided.kept.is_empty());
        assert!(!decided.ends);
    }
    let mut none = message("error", json!([]));
    none["usage"] = json!({"input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0});
    let reply = message_reply(&none, "anthropic", "claude-opus-4-5");
    assert_eq!(reply.usage.steps, 0);
}

fn fork() -> ForkRecord {
    serde_json::from_value(json!({
        "fork_id": "fork_1", "session_ref": "s", "principal": "caller", "head": "pi-head",
        "child": "pi-fork-1", "prepared_at_ms": 1, "active_at_ms": 1,
        "model": {"providerID": "anthropic", "id": "claude-opus-4-5"},
    }))
    .unwrap()
}

#[test]
fn an_interrupted_pi_base_must_name_a_failed_attempt_of_the_same_fork() {
    let f = crate::runner::stand_in::fixture();
    let fork = fork();
    let prior_run = "fork_run_abcdabcdabcdabcdabcdabcdabcdabcd";
    let ask = AskRecord {
        question: "previous question".into(),
        effort: None,
        policy: Default::default(),
        attempts: 1,
        answer: Some(decide_reply("ask-first", ForkReply::failed(RunUsage::new())).reply),
        written: None,
        run_id: Some(prior_run.into()),
        flight: None,
    };
    f.runner
        .store
        .write(&fork.session_ref, |tx| {
            tx.put_fork_ask("fork_other", "ask-first", &ask)
        })
        .unwrap();
    let flight = Flight::new(
        fork.fork_id.clone(),
        "ask-next".into(),
        1,
        "next-run".into(),
        fork.session_ref.clone(),
        fork.child.clone(),
        json!({"asked_before": true, "branch": []}),
        None,
        Value::Null,
    );
    let proof = json!({"interrupted_base_run_id": prior_run});
    assert!(
        !f.runner.pi_fork_may_rebuild(&flight, &proof),
        "a different fork's attempt is not evidence"
    );
    f.runner
        .store
        .write(&fork.session_ref, |tx| {
            tx.put_fork_ask(&fork.fork_id, "ask-first", &ask)
        })
        .unwrap();
    assert!(
        !f.runner.pi_fork_may_rebuild(&flight, &json!({})),
        "a missing saved base alone is not evidence"
    );
    #[cfg(unix)]
    assert!(f.runner.pi_fork_may_rebuild(&flight, &proof));
    #[cfg(windows)]
    assert!(
        !f.runner.pi_fork_may_rebuild(&flight, &proof),
        "Windows cannot prove no send from a surviving stage"
    );
}

#[tokio::test]
async fn retention_erases_a_pi_fork_base_even_without_the_pi_host() {
    let f = crate::runner::stand_in::fixture();
    let owner = crate::runner::stand_in::owner();
    let reference = owner.session_ref().unwrap();
    f.call(
        &owner,
        "session.send",
        crate::runner::tests::send("hello", "first"),
    )
    .await
    .unwrap();
    f.handover_finished(&reference).await;
    let dir = tempfile::tempdir().unwrap();
    let base = dir.path().join(".thalamus-fork_1.json");
    std::fs::write(&base, b"kept conversation").unwrap();
    let mut head = f.runner.session(&reference).unwrap().unwrap();
    head.content = Some(crate::runner::store::harness_content::ContentLocator::Pi {
        file: dir.path().join("session.jsonl"),
        session: "pi-head".into(),
    });
    let mut fork = fork();
    fork.session_ref = reference.clone();
    // The hour for replaying answers elapsed while the Pi host was disabled.
    fork.finished_at_ms = Some(0);
    assert!(f.runner.fork_host_of(&fork).is_none());
    f.runner
        .store
        .write(&reference, |tx| {
            tx.put_session(&head, f.runner.now())?;
            tx.put_fork(&fork.fork_id, &fork.child, &fork)
        })
        .unwrap();

    f.runner.fork_retention().await;
    assert!(
        !base.exists(),
        "the private base must not outlive the fork's record"
    );
    assert!(f
        .runner
        .store
        .read(&reference, |tx| tx.fork::<ForkRecord>(&fork.fork_id))
        .unwrap()
        .is_none());
}

fn billed() -> crate::payer::store::Billed {
    crate::payer::store::Billed {
        auth_selection: "cred-head".into(),
        account_ref: Some("acct-head".into()),
        charge_basis: Some("subscription_included".into()),
    }
}

/// A fork's answer is billed as a row-less `fork_answer` under the fork's own session,
/// with the head's login and charge basis, the admitted account, and the answer's usage
/// for its model in the strict shape.
#[test]
fn an_answer_is_billed_under_the_forks_session() {
    let row = payer_row(
        &fork(),
        "fork_run_1",
        &message("stop", json!([{"type": "text", "text": "x"}])),
        "anthropic",
        "claude-opus-4-5",
        Some("acct-admitted".into()),
        billed(),
    );
    assert_eq!(row.request_kind, "fork_answer");
    assert_eq!(row.harness, "pi");
    assert_eq!(row.session, "pi-fork-1");
    assert_eq!(row.attempt_id, "fork_run_1");
    assert_eq!(row.auth_selection, "cred-head");
    assert_eq!(row.account_ref.as_deref(), Some("acct-admitted"));
    assert_eq!(row.charge_basis.as_deref(), Some("subscription_included"));
    assert_eq!(row.outcome.as_deref(), Some("completed"));
    assert_eq!(row.provider_response_id.as_deref(), Some("msg_fork"));
    assert_eq!(row.step_ref, None);
    let usage: Value = serde_json::from_str(row.usage_json.as_deref().unwrap()).unwrap();
    assert_eq!(
        usage,
        json!({"usage_by_model": [{"model_used": "claude-opus-4-5", "usage": {
            "input_tokens": 40, "cached_input_tokens": 3000, "cache_write_tokens": 25,
            "output_tokens": 12}}]})
    );
    // Without an admission the account is the one the head's row names.
    let row = payer_row(
        &fork(),
        "fork_run_2",
        &message("toolUse", json!([])),
        "anthropic",
        "claude-opus-4-5",
        None,
        billed(),
    );
    assert_eq!(row.account_ref.as_deref(), Some("acct-head"));
    assert_eq!(row.request_kind, "fork_answer");
}

/// The one-hour part Pi's usage names is billed apart from the five-minute rest; a part
/// larger than the total is ignored, leaving the total.
#[test]
fn an_answer_bills_its_one_hour_cache_writes_apart() {
    let billed_usage = |hour: u64| {
        let mut answer = message("stop", json!([{"type": "text", "text": "x"}]));
        answer["usage"]["cacheWrite1h"] = json!(hour);
        let row = payer_row(
            &fork(),
            "fork_run_4",
            &answer,
            "anthropic",
            "claude-opus-4-5",
            None,
            billed(),
        );
        serde_json::from_str::<Value>(row.usage_json.as_deref().unwrap()).unwrap()
    };
    let split = billed_usage(20);
    assert_eq!(split["usage_by_model"][0]["cache_write_5m_tokens"], 5);
    assert_eq!(split["usage_by_model"][0]["cache_write_1h_tokens"], 20);
    assert_eq!(
        split["usage_by_model"][0]["usage"]["cache_write_tokens"],
        25
    );
    let too_large = billed_usage(30);
    assert!(
        too_large["usage_by_model"][0]
            .get("cache_write_1h_tokens")
            .is_none(),
        "{too_large}"
    );
    assert_eq!(
        too_large["usage_by_model"][0]["usage"]["cache_write_tokens"],
        25
    );
}

/// A request that reported no usage is billed as one whose usage is unknown, as every
/// row-less request is.
#[test]
fn an_answer_without_usage_is_billed_as_failed_before_row() {
    let mut none = message("error", json!([]));
    none["usage"] = json!({"input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0});
    let row = payer_row(
        &fork(),
        "fork_run_3",
        &none,
        "anthropic",
        "claude-opus-4-5",
        None,
        billed(),
    );
    assert_eq!(row.request_kind, "failed_before_row");
    assert_eq!(row.outcome.as_deref(), Some("failed"));
    assert_eq!(row.usage_json.as_deref(), Some(r#"{"usage":{}}"#));
}

/// A Pi fork's session is told apart from an OpenCode 2 child by its prefix, which keeps
/// it out of the billing roots file: the list of OpenCode 2 sessions Astrocyte reads
/// from the shared server's store.
#[test]
fn a_pi_fork_session_is_known_by_its_prefix() {
    assert!(is_fork_session("pi-fork-0123"));
    assert!(!is_fork_session("ses_fork0123"));
}
