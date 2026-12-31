use super::*;

fn assistant(id: &str, content: Value, finish: &str) -> Value {
    json!({
        "id": id, "type": "assistant",
        "model": {"providerID": "probe", "id": "probe"},
        "content": content, "finish": finish,
        "time": {"created": 1, "completed": 2},
        "tokens": {"input": 17, "output": 11, "reasoning": 0, "cache": {"read": 3, "write": 0}},
    })
}

/// A plain reply answers its text and joins the branch with its question; a reply cut at
/// the output limit answers `max_tokens`; the step's usage is the ask's.
#[test]
fn a_reply_answers_its_text_and_joins_the_branch() {
    let rows = [
        json!({"id": "msg_idle", "type": "idle"}),
        assistant(
            "msg_a",
            json!([{"type": "reasoning", "text": "hm"}, {"type": "text", "text": "The "}, {"type": "text", "text": "answer."}]),
            "stop",
        ),
    ];
    let decided = decide("msg_q", &rows);
    assert_eq!(decided.reply.answer, "The answer.");
    assert_eq!(decided.reply.finish, ForkFinish::EndTurn);
    assert_eq!(decided.reply.usage.input_tokens, Some(17));
    assert_eq!(decided.reply.usage.cached_input_tokens, Some(3));
    assert_eq!(decided.reply.usage.output_tokens, Some(11));
    assert_eq!(decided.reply.usage.steps, 1);
    assert_eq!(decided.kept, vec!["msg_q".to_owned(), "msg_a".to_owned()]);
    assert!(!decided.ends);
    let cut = decide(
        "msg_q",
        &[assistant(
            "msg_a",
            json!([{"type": "text", "text": "one two"}]),
            "length",
        )],
    );
    assert_eq!(cut.reply.finish, ForkFinish::MaxTokens);
}

/// A reply holding a tool call answers only the text before the call, refuses it and
/// ends the fork; the turn's later failed step adds no answer text.
#[test]
fn a_tool_call_answers_the_text_before_it_and_ends_the_fork() {
    let rows = [
        assistant(
            "msg_a",
            json!([
                {"type": "text", "text": "before tool"},
                {"type": "tool", "id": "call_1", "name": "board", "state": {"status": "error"}},
                {"type": "text", "text": "after tool"},
            ]),
            "tool-calls",
        ),
        json!({"id": "msg_b", "type": "assistant", "model": {"providerID": "probe", "id": "probe"},
            "content": [], "error": {"type": "unknown", "message": "fork_step_limit"}, "time": {"created": 3}}),
    ];
    let decided = decide("msg_q", &rows);
    assert_eq!(decided.reply.answer, "before tool");
    assert_eq!(decided.reply.finish, ForkFinish::ToolCallRefused);
    assert_eq!(
        decided.reply.usage.steps, 1,
        "the refused step made no model call"
    );
    assert_eq!(decided.kept, vec!["msg_q".to_owned(), "msg_a".to_owned()]);
    assert!(decided.ends);
}

/// A failed turn answers `model_error` with no text and keeps its usage; neither the
/// question nor the partial text joins the branch. A turn with no reply at all fails
/// the same way.
#[test]
fn a_failed_turn_answers_model_error_and_keeps_nothing() {
    let mut failed = assistant(
        "msg_a",
        json!([{"type": "text", "text": "partial"}]),
        "error",
    );
    failed["error"] = json!({"type": "provider", "message": "down"});
    let decided = decide("msg_q", &[failed]);
    assert_eq!(decided.reply.answer, "");
    assert_eq!(decided.reply.finish, ForkFinish::ModelError);
    assert_eq!(decided.reply.usage.input_tokens, Some(17));
    assert!(decided.kept.is_empty());
    assert!(!decided.ends);
    let none = decide("msg_q", &[]);
    assert_eq!(none.reply.finish, ForkFinish::ModelError);
    assert_eq!(none.reply.usage.steps, 0);
}

/// New request types refuse an unknown member by name, before anything else is read,
/// and a mistyped member by its own name.
#[test]
fn fork_requests_are_strict() {
    let refused = |params: Value, allowed: &[&str]| {
        strict::<Value>(&params, allowed)
            .err()
            .and_then(|refusal| refusal.detail)
            .map(|detail| detail["field"].clone())
    };
    assert_eq!(
        refused(json!({"fork_id": "f", "unexpected": true}), &["fork_id"]),
        Some(json!("unexpected"))
    );
    assert_eq!(
        refused(json!({"session_id": "s"}), &[]),
        Some(json!("session_id"))
    );
    assert!(strict::<fork_answer::ForkPrepareRequest>(&json!({}), &[]).is_ok());
    let typed = strict::<ForkAskRequest>(
        &json!({"fork_id": "f", "ask_id": 1, "question": "q"}),
        &["fork_id", "ask_id", "question"],
    );
    assert_eq!(
        typed.err().and_then(|r| r.detail),
        Some(json!({"field": "ask_id"}))
    );
}

/// A fork expires `fork_idle_s` after its last activity; an ended fork stopped taking
/// questions when it ended, and an expired one when it expired.
#[test]
fn a_fork_expires_after_its_idle_lifetime() {
    let mut fork = ForkRecord {
        fork_id: "fork_1".into(),
        session_ref: "s".into(),
        principal: "caller".into(),
        head: "ses_head".into(),
        child: "ses_forkx".into(),
        at: "msg_1".into(),
        model: json!({}),
        base: FormerBase::default(),
        account: None,
        route_decision_id: None,
        catalog: None,
        based_at_ms: 1_000,
        prepared_at_ms: 1_000,
        active_at_ms: 1_000,
        ended_at_ms: None,
        revoked: false,
        branch: Vec::new(),
        owner_principal: "owner".into(),
        finished_at_ms: None,
        child_deleted: false,
    };
    let lifetime = FORK_IDLE_S * 1000;
    assert_eq!(fork.expires_at(), 1_000 + lifetime);
    assert_eq!(fork.finished_at(1_000 + lifetime - 1), None);
    assert_eq!(fork.finished_at(1_000 + lifetime), Some(1_000 + lifetime));
    fork.ended_at_ms = Some(5_000);
    assert_eq!(fork.finished_at(5_000), Some(5_000));
}

/// A record a build before the plugin-kept base wrote has a full `base` and names no
/// message; one this build writes is read by such a build as a base nothing matches.
#[test]
fn a_fork_record_reads_across_the_change_of_its_base() {
    let earlier = json!({
        "fork_id": "fork_1", "session_ref": "s", "principal": "caller", "head": "ses_head",
        "child": "ses_forkx",
        "base": {"surface": {"managed": true}, "digest": "a".repeat(64), "parts": {},
            "newest": "msg_1", "marker": null, "model": {"providerID": "probe", "id": "probe"}},
        "prepared_at_ms": 1, "active_at_ms": 1,
    });
    let read: ForkRecord = serde_json::from_value(earlier).unwrap();
    assert_eq!(read.at, "", "an earlier build's fork names no base");
    let written = serde_json::to_value(ForkRecord {
        at: "msg_9".into(),
        model: json!({"providerID": "probe", "id": "probe"}),
        ..read
    })
    .unwrap();
    assert_eq!(written["at"], "msg_9");
    // What the earlier build requires of `base`: a surface, a digest and a model.
    for member in ["surface", "digest", "model"] {
        assert!(written["base"].get(member).is_some(), "{member}");
    }
}

/// A fork asks one question at a time: a second claim fails until the first is dropped,
/// and while a question flies the child session's calls find it.
#[test]
fn a_fork_takes_one_question_at_a_time() {
    let forks = Arc::new(Forks::default());
    let mut claim = forks.claim("fork_1").unwrap();
    assert!(forks.claim("fork_1").is_none());
    assert!(forks.busy("fork_1"));
    let flight = Arc::new(Flight::new(
        "fork_1".into(),
        "a".into(),
        1,
        "run".into(),
        "s".into(),
        "ses_child".into(),
        json!({}),
        None,
        json!({}),
    ));
    claim.fly(flight.clone());
    assert!(forks.flight("ses_child").is_some());
    // Only the first request's refusal counts.
    assert_eq!(flight.step(), 1);
    flight.refuse(Refusal::new(errors::FORK_BASE_UNAVAILABLE, "x", None));
    assert_eq!(flight.step(), 2);
    flight.refuse(Refusal::new(STEP_LIMIT, "y", None));
    assert_eq!(
        flight.refusal().map(|r| r.code),
        Some(errors::FORK_BASE_UNAVAILABLE.to_owned())
    );
    drop(claim);
    assert!(!forks.busy("fork_1"));
    assert!(forks.flight("ses_child").is_none());
    assert!(forks.claim("fork_1").is_some());
}

/// `fork_callers` is a plan member every runner accepts. On a harness that doesn't
/// declare forks (the fallback profile) any value is accepted, uninterpreted, and kept
/// verbatim in the plan's identity, which `plan_drift` and adoption compare. Pi validates
/// callers because it declares forks. On OpenCode 2, a malformed value is refused at
/// dispatch as `invalid_params {field: "plan.fork_callers"}` with nothing written, and a valid one
/// admits the session with the member in its frozen plan identity and records its
/// callers.
#[tokio::test]
async fn fork_callers_is_accepted_everywhere_and_checked_where_forks_are_declared() {
    use crate::runner::plan::{identity, PlanSpec};
    let mut plan = crate::runner::tests::worker_plan();
    for malformed in [
        json!(null),
        json!("x"),
        json!(["a", 1]),
        json!([""]),
        json!(["d", "d"]),
    ] {
        plan["fork_callers"] = malformed.clone();
        let object = plan.as_object().unwrap();
        assert!(
            PlanSpec::decode(object, false, GROUPS).is_ok(),
            "the fallback profile keeps {malformed} uninterpreted"
        );
        assert_eq!(fork_answer::check_plan(object, GROUPS), Ok(()));
        assert!(fork_answer::check_plan(object, GROUPS_PI).is_err());
        let mut without = object.clone();
        without.remove("fork_callers");
        assert_ne!(
            identity(object).unwrap(),
            identity(&without).unwrap(),
            "the member is part of the frozen plan"
        );
    }

    let f = crate::runner::stand_in::fixture();
    let owner = crate::runner::stand_in::owner();
    let reference = owner.session_ref().unwrap();
    let mut params = crate::runner::tests::send("hello", "first");
    params["plan"] = crate::runner::tests::worker_plan();
    params["plan"]["fork_callers"] = json!(["prefrontal-core", "prefrontal-core"]);
    let refused = f
        .call(&owner, "session.send", params.clone())
        .await
        .unwrap_err();
    assert_eq!(refused.code, errors::INVALID_PARAMS);
    assert_eq!(refused.detail, Some(json!({"field": "plan.fork_callers"})));
    assert!(
        f.runner.session(&reference).unwrap().is_none(),
        "nothing written"
    );

    params["plan"]["fork_callers"] = json!(["prefrontal-core"]);
    f.call(&owner, "session.send", params.clone())
        .await
        .unwrap();
    let session = f.runner.session(&reference).unwrap().unwrap();
    assert_eq!(
        session.plan_identity,
        Some(identity(params["plan"].as_object().unwrap()).unwrap())
    );
    assert_eq!(
        f.runner
            .store
            .read(&reference, |tx| tx.fork_callers())
            .unwrap(),
        Some(vec!["prefrontal-core".to_owned()])
    );
}

/// Prepare admits only a principal the plan lists in `fork_callers`, the session's owner
/// included: a session whose plan names none admits nobody. A listed caller without a
/// served request is refused `fork_base_unavailable`.
#[tokio::test]
async fn fork_prepare_admits_only_listed_callers() {
    let f = crate::runner::stand_in::fixture();
    let owner = crate::runner::stand_in::owner();
    let mut params = crate::runner::tests::send("hello", "first");
    params["plan"] = crate::runner::tests::worker_plan();
    f.call(&owner, "session.send", params).await.unwrap();
    let refused = f
        .call(&owner, ops::SESSION_FORK_PREPARE, json!({}))
        .await
        .unwrap_err();
    assert_eq!(refused.code, errors::SCOPE_OWNER_MISMATCH);
    let refused = f
        .call(
            &owner,
            ops::SESSION_FORK_PREPARE,
            json!({"unexpected": true}),
        )
        .await
        .unwrap_err();
    assert_eq!(refused.detail, Some(json!({"field": "unexpected"})));
    let unknown = f
        .call(
            &owner,
            ops::SESSION_FORK_ASK,
            json!({"fork_id": "fork_none", "ask_id": "a", "question": "q"}),
        )
        .await
        .unwrap_err();
    assert_eq!(unknown.code, errors::UNKNOWN_FORK);
    let reference = owner.session_ref().unwrap();
    // A caller is listed by its bare module id, as a plan's readers are. The same module
    // spelled `reserved:<module id>` names nobody, so it admits nobody.
    f.runner
        .store
        .write(&reference, |tx| {
            tx.put_fork_callers(&["reserved:prefrontal-core".to_owned()])
        })
        .unwrap();
    let refused = f
        .call(&owner, ops::SESSION_FORK_PREPARE, json!({}))
        .await
        .unwrap_err();
    assert_eq!(refused.code, errors::SCOPE_OWNER_MISMATCH);
    f.runner
        .store
        .write(&reference, |tx| {
            tx.put_fork_callers(&["prefrontal-core".to_owned()])
        })
        .unwrap();
    // The stand-in host serves no forks: a listed caller gets as far as the host.
    let refused = f
        .call(&owner, ops::SESSION_FORK_PREPARE, json!({}))
        .await
        .unwrap_err();
    assert_eq!(refused.code, errors::FORK_UNSUPPORTED);
}

#[test]
fn a_failing_child_delete_backs_off_and_is_logged_once_per_reason() {
    let forks = Forks::default();
    assert!(forks.delete_due("fork_1", 0), "never tried");
    assert!(
        forks.delete_failed("fork_1", 1_000, "transport"),
        "the first failure"
    );
    assert!(!forks.delete_due("fork_1", 1_000 + 1_999));
    assert!(forks.delete_due("fork_1", 1_000 + 2_000));
    assert!(
        !forks.delete_failed("fork_1", 3_000, "transport"),
        "the same reason again"
    );
    assert!(!forks.delete_due("fork_1", 3_000 + 3_999));
    assert!(forks.delete_due("fork_1", 3_000 + 4_000));
    let mut now = 7_000;
    for _ in 0..20 {
        forks.delete_failed("fork_1", now, "transport");
        now += 1_000_000;
    }
    let last = now - 1_000_000;
    assert!(
        !forks.delete_due("fork_1", last + 299_999),
        "the wait is capped at 5 min"
    );
    assert!(forks.delete_due("fork_1", last + 300_000));
    assert!(
        forks.delete_failed("fork_1", now, "refused"),
        "a new reason"
    );
    assert!(
        forks.delete_due("fork_2", now),
        "each fork waits on its own"
    );
    assert_eq!(forks.delete_done("fork_1"), Some(23));
    assert!(forks.delete_due("fork_1", now));
    assert_eq!(forks.delete_done("fork_2"), None);
}

/// A stand-in session whose plan lets `callers` prepare forks, with its first turn
/// answered, so it has sent a request a fork could be based on.
async fn forkable(callers: Value) -> (crate::runner::stand_in::Fixture, Binding, String) {
    let f = crate::runner::stand_in::fixture();
    forkable_with(f, callers).await
}

async fn forkable_with(
    f: crate::runner::stand_in::Fixture,
    callers: Value,
) -> (crate::runner::stand_in::Fixture, Binding, String) {
    let owner = crate::runner::stand_in::owner();
    let reference = owner.session_ref().unwrap();
    let mut params = crate::runner::tests::send("hello", "first");
    params["plan"] = crate::runner::tests::worker_plan();
    params["plan"]["fork_callers"] = callers;
    f.call(&owner, "session.send", params).await.unwrap();
    f.handover_finished(&reference).await;
    f.host.answer(&f.host.only(), "answer");
    f.observe(&reference).await;
    (f, owner, reference)
}

#[tokio::test]
async fn oversized_fork_tool_and_replayed_ask_do_not_write_the_head() {
    use crate::native_tools::{result_intake::CUT_TOOL_RESULTS, Outcome};

    let f = crate::runner::stand_in::fixture();
    let forks = Arc::new(super::stand_in::StandInForks::default());
    assert!(f.host.forks.set(forks.clone()).is_ok());
    f.host
        .serves_admitted
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let provider_tool = ("aft".into(), "read".into());
    f.provider
        .read_only_tools
        .lock()
        .unwrap()
        .insert(provider_tool.clone());
    f.provider
        .tool_replies
        .lock()
        .unwrap()
        .insert(provider_tool, json!("x".repeat(65_537)));
    let (f, owner, reference) = forkable_with(f, json!(["prefrontal-core"])).await;
    f.runner.set_fork_tools_on(owner.harness(), true);
    let prepared = f
        .call(&owner, ops::SESSION_FORK_PREPARE, json!({}))
        .await
        .unwrap();
    let fork_id = prepared["fork_id"].as_str().unwrap();
    let fork: ForkRecord = f
        .runner
        .store
        .read(&reference, |tx| tx.fork(fork_id))
        .unwrap()
        .unwrap();
    let ask_id = "side";
    let question = "What did the file contain?";
    let run_id = "fork-run-test";
    let policy = tools::AskPolicy {
        allowed_tools: Some(vec!["read".into()]),
        framing: None,
    };

    // The stand-in does not send questions. Start at the durable, admitted flight a
    // host would receive, then exercise the runner's dispatch and answer/replay path.
    let flight = Arc::new(Flight::new(
        fork_id.into(),
        ask_id.into(),
        1,
        run_id.into(),
        reference.clone(),
        fork.child.clone(),
        json!({}),
        None,
        json!({}),
    ));
    let ask: AskRecord = serde_json::from_value(json!({
        "question": question, "allowed_tools":["read"], "attempts":1,
        "flight":{"attempt":1,"run_id":run_id,"question_mid":ask_id,"steps":1},
    }))
    .unwrap();
    f.runner
        .store
        .write(&reference, |tx| tx.put_fork_ask(fork_id, ask_id, &ask))
        .unwrap();
    assert_eq!(flight.step(), 1);
    let run = Arc::new(tools::ToolRun::new(
        &flight,
        policy,
        tokio::time::Instant::now() + std::time::Duration::from_secs(5),
    ));
    assert!(flight.tool_run.set(run.clone()).is_ok());
    let mut claim = forks.forks().claim(fork_id).unwrap();
    claim.fly(flight);
    let generation = f
        .runner
        .session(&reference)
        .unwrap()
        .unwrap()
        .registrations_generation;
    f.runner
        .fork_tool_base(owner.harness(), fork_id, run_id, generation);
    let head_history = || {
        f.call(
            &owner,
            "session.history",
            json!({"limit":50, "form":"display"}),
        )
    };
    let head = head_history().await.unwrap();
    let head_events = || f.runner.store.events_after(&reference, None, 100).unwrap();
    let events = head_events();
    let calls = || {
        f.provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, req)| req["fork_id"] == fork_id)
            .map(|(_, req)| req.clone())
            .collect::<Vec<_>>()
    };

    let refused = f
        .runner
        .fork_tool_execute(
            owner.harness(),
            fork_id,
            run_id,
            1,
            "bash",
            "denied",
            json!({}),
            None,
        )
        .await;
    assert_eq!(
        json!(refused)["result"]["content"][0]["text"],
        tools::TOOL_REFUSAL
    );
    assert!(calls().is_empty());
    let outcome = f
        .runner
        .fork_tool_execute(
            owner.harness(),
            fork_id,
            run_id,
            1,
            "read",
            "read-call",
            json!({"path":"synthetic.txt"}),
            None,
        )
        .await;
    let dispatched = calls();
    let [dispatch] = dispatched.as_slice() else {
        panic!(
            "expected one request from the admitted fork tool, got {}",
            dispatched.len()
        )
    };
    let key = dispatch["call_key"].as_str().unwrap();
    if CUT_TOOL_RESULTS {
        assert_eq!(
            outcome,
            Outcome::Completed {
                result: json!({"content":[
                    {"type":"text", "text":"x".repeat(51_200)},
                    {"type":"text", "text":"\n[The runner cut this result: 0 more lines (14337 bytes) were left out.]"}
                ]})
            }
        );
    } else {
        assert_eq!(json!(outcome)["code"], "tool_result_too_large");
    }
    run.close(tools::RunClose::Finished);
    let mut answer = decide(
        ask_id,
        &[assistant(
            "fork-reply",
            json!([{"type":"text","text":"done"}]),
            "stop",
        )],
    );
    assert!(!f
        .runner
        .fork_answered(forks.as_ref(), &fork, ask_id, run_id, &mut answer)
        .unwrap());
    drop(claim);
    let request =
        json!({"fork_id":fork_id,"ask_id":ask_id,"question":question,"allowed_tools":["read"]});
    assert_eq!(
        f.call(&owner, ops::SESSION_FORK_ASK, request)
            .await
            .unwrap(),
        json!(answer.reply)
    );
    assert_eq!(calls(), dispatched);
    assert_eq!(head_history().await.unwrap(), head);
    assert_eq!(head_events(), events);
    assert!(f
        .runner
        .tool_call_record(&reference, key)
        .unwrap()
        .is_none());
    assert!(f
        .runner
        .store
        .read(&reference, |tx| tx.result_cut(key))
        .unwrap()
        .is_none());
}

/// The model copies the numbers that its request shows before each message. A caller never sees
/// them, also when it asks again for the stored answer. The fork's next request repeats what the
/// model wrote.
#[tokio::test]
async fn a_side_answer_is_told_without_message_numbers_and_repeated_to_the_model_as_written() {
    let written = "\u{a7}12\u{a7} The file is empty, see \u{a7}7\u{a7}.";
    for (numbered, told) in [(true, "The file is empty, see."), (false, written)] {
        let f = crate::runner::stand_in::fixture();
        let forks = Arc::new(super::stand_in::StandInForks::default());
        assert!(f.host.forks.set(forks.clone()).is_ok());
        f.host
            .serves_admitted
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let (f, owner, reference) = forkable_with(f, json!(["prefrontal-core"])).await;
        let mut session = f.runner.session(&reference).unwrap().unwrap();
        session.render_tags = numbered;
        f.runner
            .store
            .write(&reference, |tx| tx.put_session(&session, 0))
            .unwrap();
        f.runner.store.content.forget_replies(&reference);
        let prepared = f
            .call(&owner, ops::SESSION_FORK_PREPARE, json!({}))
            .await
            .unwrap();
        let fork_id = prepared["fork_id"].as_str().unwrap();
        let stored = || -> ForkRecord {
            let read = f.runner.store.read(&reference, |tx| tx.fork(fork_id));
            read.unwrap().unwrap()
        };
        let ask: AskRecord = serde_json::from_value(json!({
            "question": "What is in it?", "attempts": 1,
            "flight": {"attempt": 1, "run_id": "fork-run", "question_mid": "side", "steps": 1},
        }))
        .unwrap();
        f.runner
            .store
            .write(&reference, |tx| tx.put_fork_ask(fork_id, "side", &ask))
            .unwrap();
        let reply = assistant(
            "fork-reply",
            json!([{"type": "text", "text": written}]),
            "stop",
        );
        let mut answer = decide("side", &[reply]);
        answer.kept = vec!["side".into()];
        f.runner
            .fork_answered(forks.as_ref(), &stored(), "side", "fork-run", &mut answer)
            .unwrap();
        assert_eq!(answer.reply.answer, told, "numbered: {numbered}");
        let request = json!({"fork_id": fork_id, "ask_id": "side", "question": "What is in it?"});
        let again = f
            .call(&owner, ops::SESSION_FORK_ASK, request)
            .await
            .unwrap();
        assert_eq!(again, json!(answer.reply));
        let branch = f.runner.fork_branch(&stored());
        assert_eq!(branch, [("What is in it?".to_owned(), written.to_owned())]);
    }
}

/// A refresh of generation `generation` whose plan lets `callers` prepare forks.
fn refresh_with_callers(callers: Value, generation: u64) -> Value {
    let mut plan = crate::runner::tests::worker_plan();
    plan["fork_callers"] = callers;
    json!({"plan": plan, "policy": "immediately", "generation": generation})
}

/// A refresh's fork callers take effect when its generation is newly accepted, and only
/// then. A verbatim repeat of an older generation is answered from what was stored and
/// writes nothing (llm-runner §10.2): it neither puts back a caller a later generation
/// removed nor revokes the forks of a caller that later generation added.
#[tokio::test]
async fn a_repeated_older_refresh_leaves_the_fork_callers_and_forks_as_they_are() {
    let (f, owner, reference) = forkable(json!(["prefrontal-core"])).await;
    let older = refresh_with_callers(json!(["prefrontal-core"]), 1);
    let first = f
        .call(&owner, "session.refresh", older.clone())
        .await
        .unwrap();
    f.call(
        &owner,
        "session.refresh",
        refresh_with_callers(json!(["someone-else"]), 2),
    )
    .await
    .unwrap();
    let callers = || {
        f.runner
            .store
            .read(&reference, |tx| tx.fork_callers())
            .unwrap()
    };
    assert_eq!(callers(), Some(vec!["someone-else".to_owned()]));
    // A fork the caller generation 2 added prepared since.
    let fork: ForkRecord = serde_json::from_value(json!({
        "fork_id": "fork_added", "session_ref": reference, "principal": "someone-else",
        "head": "head", "child": "ses_forkadded", "prepared_at_ms": 1, "active_at_ms": 1
    }))
    .unwrap();
    f.runner
        .store
        .write(&reference, |tx| {
            tx.put_fork(&fork.fork_id, &fork.child, &fork)
        })
        .unwrap();

    let repeat = f.call(&owner, "session.refresh", older).await.unwrap();
    assert_eq!(
        repeat, first,
        "a repeat is answered as it was the first time"
    );
    assert_eq!(
        callers(),
        Some(vec!["someone-else".to_owned()]),
        "the repeat put back a caller generation 2 removed"
    );
    let stored: ForkRecord = f
        .runner
        .store
        .read(&reference, |tx| tx.fork("fork_added"))
        .unwrap()
        .unwrap();
    assert!(
        !stored.revoked,
        "the repeat revoked a fork of a caller generation 2 added"
    );
}

/// A prepare checks its caller again where it stores the fork. A refresh that drops the
/// caller while the prepare waits on the host for the head's model revokes the forks
/// stored by then; the waiting prepare stores none and is refused, so no fork of a
/// dropped caller outlives its revocation.
#[tokio::test]
async fn a_refresh_dropping_the_caller_while_a_prepare_waits_refuses_that_prepare() {
    let (f, owner, reference) = forkable(json!(["prefrontal-core"])).await;
    let forks = Arc::new(super::stand_in::StandInForks::default());
    assert!(f.host.forks.set(forks.clone()).is_ok());
    // A listed caller is prepared a fork.
    let first = f.call(&owner, ops::SESSION_FORK_PREPARE, json!({})).await;
    assert!(first.is_ok(), "{first:?}");
    let (asked, on_asked) = tokio::sync::oneshot::channel();
    let (resume, on_resume) = tokio::sync::oneshot::channel();
    *forks.pause_next_model.lock().unwrap() = Some((asked, on_resume));

    let prepare = f.call(&owner, ops::SESSION_FORK_PREPARE, json!({}));
    let meanwhile = async {
        on_asked.await.unwrap();
        f.call(
            &owner,
            "session.refresh",
            refresh_with_callers(json!(["someone-else"]), 1),
        )
        .await
        .unwrap();
        resume.send(()).unwrap();
    };
    let (prepared, ()) = tokio::join!(prepare, meanwhile);
    let refused = prepared.expect_err("a fork was prepared for a dropped caller");
    assert_eq!(refused.code, errors::SCOPE_OWNER_MISMATCH);
    let stored: Vec<ForkRecord> = f
        .runner
        .store
        .read(&reference, |tx| tx.session_forks())
        .unwrap();
    // Only the fork prepared before the refresh, which the refresh revoked.
    assert_eq!(stored.len(), 1, "{stored:?}");
    assert!(stored[0].revoked, "{stored:?}");
}

/// Prepare gives a fork id only for a head with a model request its host served by the
/// fork's base. A head whose only prompt is stored, its reply not finished, has sent no
/// request a fork could be based on: `fork_base_unavailable`, and no fork is stored. A
/// head with an earlier served request and a newer prompt still waiting for its reply
/// prepares: the base is the request served by then.
#[tokio::test]
async fn a_fork_is_prepared_only_on_a_head_with_a_served_request() {
    let f = crate::runner::stand_in::fixture();
    let owner = crate::runner::stand_in::owner();
    let reference = owner.session_ref().unwrap();
    assert!(f
        .host
        .forks
        .set(Arc::new(super::stand_in::StandInForks::default()))
        .is_ok());
    let mut params = crate::runner::tests::send("hello", "first");
    params["plan"] = crate::runner::tests::worker_plan();
    params["plan"]["fork_callers"] = json!(["prefrontal-core"]);
    f.call(&owner, "session.send", params).await.unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    let session = f.runner.session(&reference).unwrap().unwrap();
    assert!(
        f.runner
            .store
            .read(&reference, |tx| tx.newest_host_mid(&session.lineage))
            .unwrap()
            .is_some(),
        "the prompt is stored"
    );
    let refused = f
        .call(&owner, ops::SESSION_FORK_PREPARE, json!({}))
        .await
        .expect_err("a fork was prepared on a head that served no request");
    assert_eq!(refused.code, errors::FORK_BASE_UNAVAILABLE);
    let stored: Vec<ForkRecord> = f
        .runner
        .store
        .read(&reference, |tx| tx.session_forks())
        .unwrap();
    assert!(stored.is_empty(), "{stored:?}");

    // The first turn is answered, and a second prompt waits for its reply.
    f.host.answer(&f.host.only(), "answer");
    f.observe(&reference).await;
    f.call(
        &owner,
        "session.send",
        crate::runner::tests::send("next", "second"),
    )
    .await
    .unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    let prepared = f.call(&owner, ops::SESSION_FORK_PREPARE, json!({})).await;
    assert!(prepared.is_ok(), "{prepared:?}");
}

fn retired(session_ref: &str) -> ForkRecord {
    serde_json::from_value(json!({
        "fork_id": "fork_old", "session_ref": session_ref, "principal": "caller",
        "head": "ses_head", "child": "ses_forkx", "at": "msg_1", "model": {},
        "prepared_at_ms": 1, "active_at_ms": 1,
    }))
    .unwrap()
}

/// The record of a chat that was over when its computer's backup was made names the folders of
/// that computer. Whatever lies there on this one isn't the module's to delete, and the
/// fork's clean-up doesn't wait for it.
#[tokio::test]
async fn a_forks_files_are_erased_only_in_the_modules_folder() {
    use crate::runner::host::PrivateHostPaths;
    use crate::runner::store::harness_content::ContentLocator;

    let f = crate::runner::stand_in::fixture_for(crate::runner::host::PI);
    let mut owner = crate::runner::stand_in::owner();
    owner.identity = subc_protocol::BindIdentity::new(crate::runner::host::PI, "forked");
    let hello = json!({"prompt": "hello", "send_id": "first"});
    f.call(&owner, "session.send", hello).await.unwrap();
    let reference = owner.session_ref().unwrap();
    f.handover_finished(&reference).await;
    let root = f._dir.path().canonicalize().unwrap();
    let (data, elsewhere) = (root.join("data"), root.join("another-computers-data"));
    std::fs::create_dir(&data).unwrap();
    f.runner.set_harness_move_root(data.clone());
    let fork = retired(&reference);
    let id = "0c5c1f0e-0000-4000-8000-000000000001".to_owned();
    for (folder, erased) in [(&data, true), (&elsewhere, false)] {
        let chat = folder.join(&id);
        let claude = chat
            .join("config/projects/-work")
            .join(format!("{id}.jsonl"));
        let steps = chat.join("home/.gemini/antigravity-cli/conversations");
        for content in [
            ContentLocator::Pi {
                file: chat.join("session.jsonl"),
                session: id.clone(),
            },
            ContentLocator::ClaudeCode {
                file: claude,
                session: id.clone(),
            },
            ContentLocator::Antigravity {
                file: steps.join(format!("{id}.db")),
                session: id.clone(),
                executable: "/agent".into(),
                version: "1".into(),
                sha256: "0".into(),
            },
        ] {
            let harness = content.harness();
            let mut session = f.runner.session(&reference).unwrap().unwrap();
            session.content = Some(content);
            session.launch.private_host_paths = Some(PrivateHostPaths {
                holder_id: "pi-forked".into(),
                session_dir: chat.clone(),
            });
            f.runner
                .store
                .write(&reference, |tx| tx.put_session(&session, 1))
                .unwrap();
            let base = match harness {
                crate::runner::host::PI => chat.join(".thalamus-fork_old.json"),
                crate::runner::host::CLAUDE_CODE => {
                    claude_code::base_path(&f.runner, &fork).unwrap().unwrap()
                }
                _ => antigravity::base_path(&f.runner, &fork).unwrap().unwrap(),
            };
            assert!(base.starts_with(folder), "{base:?}");
            std::fs::create_dir_all(base.parent().unwrap()).unwrap();
            std::fs::write(&base, b"{}").unwrap();
            let done = match harness {
                crate::runner::host::PI => pi::remove_base(&f.runner, &fork),
                crate::runner::host::CLAUDE_CODE => claude_code::erase_base(&f.runner, &fork),
                _ => antigravity::erase_base(&f.runner, &fork),
            };
            assert!(done, "{harness}: the clean-up goes on");
            assert_eq!(!base.exists(), erased, "{harness}: {base:?}");
        }
    }
}

/// After a restart of the module, the account of a head that hasn't run since isn't known.
/// Routing is asked all the same: without an answer the plugin would take a sign-in of its own.
#[tokio::test]
async fn a_fork_without_a_known_account_keeps_the_choice_and_paid_credits_routing_names() {
    let f = crate::runner::stand_in::fixture();
    let forks = Arc::new(super::stand_in::StandInForks::default());
    assert!(f.host.forks.set(forks).is_ok());
    let (f, _owner, reference) = forkable_with(f, json!(["prefrontal-core"])).await;
    let fake = crate::routing::tests::Fake::new();
    *fake.answer.lock().unwrap() = Ok(json!({
        "account": {"account_id": "a", "credential_id": "c"},
        "paid_credits": true,
    }));
    f.runner
        .set_routing(crate::routing::Relay::new(fake.clone()));
    let flight = |model: Value| {
        let mut fork = retired(&reference);
        fork.model = model;
        let ask: AskRecord = serde_json::from_value(json!({
            "question":"side", "attempts":1,
            "flight":{"attempt":1,"run_id":"fork-run","question_mid":"msg_question"},
        }))
        .unwrap();
        f.runner
            .store
            .write(&reference, |tx| tx.put_fork_ask(&fork.fork_id, "ask", &ask))
            .unwrap();
        Flight::of(
            &fork,
            "ask",
            ask.flight.as_ref().unwrap(),
            json!({}),
            json!({}),
        )
    };
    let known = flight(json!({"providerID": "anthropic", "id": "opus"}));
    f.runner.fork_admit(&known).await.unwrap();
    assert_eq!(known.routing_reply(false)["choice"]["account_id"], "a");
    assert!(known.routing_reply(false)["choice"]
        .get("paid_credits")
        .is_none());
    assert_eq!(known.routing_reply(true)["choice"]["paid_credits"], true);
    let stored_flight = f
        .runner
        .store
        .read(&reference, |tx| {
            tx.fork_ask::<AskRecord>(&known.fork_id, "ask")
        })
        .unwrap()
        .unwrap()
        .flight
        .unwrap();
    assert!(stored_flight.paid_credits);
    let asked = fake.account_requests().pop().unwrap();
    assert_eq!(asked["provider"], "anthropic");
    assert_eq!(asked["model"], "opus");
    assert!(asked.get("requested_account").is_none(), "{asked}");

    // A company gateway's model is named by the provider it serves; routing gets its own name.
    let gateway = std::collections::BTreeMap::from([("acme".to_owned(), "anthropic".to_owned())]);
    f.runner.serves.1.replace(gateway);
    f.runner
        .store
        .write(&reference, |tx| {
            let mut session = tx.session::<SessionRecord>()?.unwrap();
            session.head_selection = Default::default();
            session.launch.model = Some(crate::management::OpenModel {
                provider: "acme".into(),
                id: "opus".into(),
            });
            tx.put_session(&session, f.runner.now())
        })
        .unwrap();
    for (model, provider) in [("opus", "acme"), ("haiku", "anthropic")] {
        let asks = flight(json!({"providerID": "anthropic", "id": model}));
        f.runner.fork_admit(&asks).await.unwrap();
        let asked = fake.account_requests().pop().unwrap();
        assert_eq!(
            (&asked["provider"], &asked["model"]),
            (&json!(provider), &json!(model))
        );
    }

    *fake.answer.lock().unwrap() = Err(json!({"code": "account_pool_exhausted"}));
    let refused = flight(json!({"providerID": "anthropic", "id": "opus"}));
    f.runner.fork_admit(&refused).await.unwrap_err();
    assert_eq!(refused.routing_reply(false), json!({"choice": null}));
}

#[test]
fn fork_flight_reads_an_older_record_without_a_budget_hold() {
    let old = json!({"attempt":1,"run_id":"side-run","question_mid":"side"});
    let record: FlightRecord = serde_json::from_value(old.clone()).unwrap();
    assert!(record.budget_hold.is_none());
    assert_eq!(json!(record), old);
}

fn held_fork_ask(steps: u64, settled: &[u64]) -> AskRecord {
    serde_json::from_value(json!({
        "question":"side", "attempts":1, "allowed_tools":[],
        "flight":{"attempt":1,"run_id":"side-run","question_mid":"side","steps":steps,
            "settled_steps":settled,
            "budget_hold":{"hold_id":"fork-hold","expires_at_ms":2000000,"admission_id":"fork-admission"}},
    })).unwrap()
}

#[tokio::test]
async fn stopped_fork_gives_back_only_holds_with_no_unaccounted_request() {
    let (f, _, reference) = forkable(json!([])).await;
    let host = super::stand_in::StandInForks::default();
    let fork = retired(&reference);
    for (steps, settled, releases) in [
        (0, &[][..], true),
        (1, &[1][..], true),
        (1, &[][..], false),
        (2, &[1][..], false),
        (2, &[2][..], false),
        (2, &[1, 2][..], true),
    ] {
        let ask = held_fork_ask(steps, settled);
        f.runner
            .store
            .write(&reference, |tx| {
                tx.put_fork(&fork.fork_id, &fork.child, &fork)?;
                tx.put_fork_ask(&fork.fork_id, "side", &ask)
            })
            .unwrap();
        let mut stopped = decide_reply("side", ForkReply::failed(RunUsage::new()));
        f.runner
            .fork_answered(&host, &fork, "side", "side-run", &mut stopped)
            .unwrap();
        let release = f.runner.store.next_budget_release().unwrap();
        assert_eq!(
            release.is_some(),
            releases,
            "grants={steps}, accounted={settled:?}"
        );
        if let Some(release) = release {
            assert_eq!(release.hold_id, "fork-hold");
            f.runner
                .store
                .settle_budget_release(&release, true, 1_000)
                .unwrap();
        }
    }
}

#[tokio::test]
async fn fork_restart_does_not_queue_an_already_settled_release_again() {
    let (f, _, reference) = forkable(json!([])).await;
    let host = super::stand_in::StandInForks::default();
    let fork = retired(&reference);
    f.runner
        .store
        .write(&reference, |tx| {
            tx.put_fork(&fork.fork_id, &fork.child, &fork)?;
            tx.put_fork_ask(&fork.fork_id, "side", &held_fork_ask(1, &[1]))
        })
        .unwrap();
    f.runner.fork_recover(&host, &fork).await.unwrap();
    let release = f.runner.store.next_budget_release().unwrap().unwrap();
    assert_eq!(release.hold_id, "fork-hold");
    assert_eq!(release.ended_run_id.as_deref(), Some("side-run"));
    f.runner
        .store
        .settle_budget_release(&release, true, 1_000)
        .unwrap();
    f.runner.fork_recover(&host, &fork).await.unwrap();
    assert!(f.runner.store.next_budget_release().unwrap().is_none());
}

/// The stored ask's flight, as the runner has it once routing gave it an account.
fn asking(runner: &Runner, fork: &ForkRecord, ask: &AskRecord) -> Arc<Flight> {
    runner
        .store
        .write(&fork.session_ref, |tx| {
            tx.put_fork(&fork.fork_id, &fork.child, fork)?;
            tx.put_fork_ask(&fork.fork_id, "side", ask)
        })
        .unwrap();
    let record = ask.flight.as_ref().unwrap();
    let flight = Arc::new(Flight::of(fork, "side", record, json!({}), json!({})));
    flight.admit(crate::routing::ForkAdmitted {
        module: "router".into(),
        admission_id: "fork-admission".into(),
        service_tier: None,
        decision_lease_until_ms: None,
        account: crate::routing::Choice {
            account_id: "a".into(),
            credential_id: "fork-credential".into(),
            paid_credits: record.paid_credits,
            method: Some("oauth".into()),
            provider: None,
        },
        budget_hold: record.budget_hold.clone(),
    });
    flight
}

/// The question ends while the budget owner is asked for its first hold. The hold that the
/// owner places then belongs to nobody, and is given back, also when the owner didn't say how
/// long it keeps it.
#[tokio::test]
async fn a_hold_that_comes_for_an_ended_question_is_given_back() {
    let (f, _, reference) = forkable(json!([])).await;
    let fake = crate::routing::tests::Fake::new();
    fake.budget_lists
        .lock()
        .unwrap()
        .insert(cortexkit_role_budget::BUDGET_UNPRICED_EXTEND_CAPABILITY.into());
    *fake.verdict_reply.lock().unwrap() = Ok(json!({"decision":"allow","hold_id":"late-hold"}));
    let (entered, waiting) = tokio::sync::oneshot::channel();
    let (answer, unblock) = tokio::sync::oneshot::channel();
    *fake.verdict_gate.lock().unwrap() = Some((entered, unblock));
    f.runner
        .set_routing(crate::routing::Relay::new(fake.clone()));
    let fork = retired(&reference);
    let mut ask = held_fork_ask(1, &[1]);
    let record = ask.flight.as_mut().unwrap();
    record.admission = Some(("fork-admission".into(), "router".into()));
    record.budget_hold = None;
    record.paid_credits = true;
    let flight = asking(&f.runner, &fork, &ask);
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
    let (runner, asks) = (f.runner.clone(), flight.clone());
    let check = tokio::spawn(async move { runner.check_fork_spend(&asks, deadline).await });
    waiting.await.unwrap();
    f.runner
        .fork_refused_attempt(&fork, "side", "side-run", false)
        .unwrap();
    assert!(f.runner.store.next_budget_release().unwrap().is_none());
    answer.send(()).unwrap();
    assert_eq!(check.await.unwrap().unwrap_err().code, NOT_ASKING);
    let release = f.runner.store.next_budget_release().unwrap().unwrap();
    assert_eq!(release.hold_id, "late-hold");
}

async fn later_fork_step(verdict: Value, unheld_paid_credits: Option<bool>) -> (Value, u64) {
    let f = crate::runner::stand_in::fixture();
    let host = Arc::new(super::stand_in::StandInForks::default());
    assert!(f.host.forks.set(host.clone()).is_ok());
    let (f, owner, reference) = forkable_with(f, json!(["prefrontal-core"])).await;
    let fake = crate::routing::tests::Fake::new();
    fake.budget_lists
        .lock()
        .unwrap()
        .insert(cortexkit_role_budget::BUDGET_UNPRICED_EXTEND_CAPABILITY.into());
    *fake.verdict_reply.lock().unwrap() = Ok(verdict);
    f.runner
        .set_routing(crate::routing::Relay::new(fake.clone()));
    let fork = retired(&reference);
    let mut ask = held_fork_ask(1, &[1]);
    let record = ask.flight.as_mut().unwrap();
    record.admission = Some(("fork-admission".into(), "router".into()));
    if let Some(mark) = unheld_paid_credits {
        record.budget_hold = None;
        record.paid_credits = mark;
    }
    let flight = asking(&f.runner, &fork, &ask);
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    assert!(flight
        .tool_run
        .set(Arc::new(tools::ToolRun::new(&flight, ask.policy, deadline)))
        .is_ok());
    let mut claim = host.forks().claim(&fork.fork_id).unwrap();
    claim.fly(flight.clone());
    let decision = f
        .runner
        .fork_step_for(owner.harness(), &fork.fork_id, &flight.run_id)
        .await;
    let calls = fake.calls.lock().unwrap();
    let asked: Vec<_> = calls
        .iter()
        .filter(|(_, op, _)| op == "budget.verdict")
        .collect();
    if unheld_paid_credits == Some(false) {
        assert!(asked.is_empty(), "the plan covers this step: {asked:?}");
        return (decision, flight.steps());
    }
    let [(_, _, question)] = asked.as_slice() else {
        panic!("expected one verdict before the grant, got {asked:?}")
    };
    assert_eq!(question["credential_id"], "fork-credential");
    if unheld_paid_credits == Some(true) {
        assert_eq!(question["request_id"], "fork-admission");
        assert_eq!(question["est_cost_nanos"], 0);
        assert!(question.get("hold_id").is_none());
    } else {
        assert_eq!(question["hold_id"], "fork-hold");
        assert_eq!(
            question["request_id"],
            crate::runner::spend_check::verdict_id(
                "fork-admission",
                "side-run",
                2,
                "fork-credential"
            )
        );
        assert!(question.get("est_cost_nanos").is_none());
    }
    assert!(!f.runner.stopped_at_spending_limit(&reference));
    (decision, flight.steps())
}

#[tokio::test]
async fn second_fork_step_asks_the_budget_owner_on_the_forks_own_hold() {
    for verdict in [json!({"decision":"allow"}), json!({"unreadable":"answer"})] {
        let (grant, steps) = later_fork_step(verdict, None).await;
        assert_eq!(grant["step"], 2);
        assert_eq!(steps, 2);
    }
}

#[tokio::test]
async fn paid_credits_second_fork_step_without_a_hold_checks_only_a_marked_plan() {
    for marked in [true, false] {
        let (grant, steps) = later_fork_step(json!({"decision":"allow"}), Some(marked)).await;
        assert_eq!(grant["step"], 2);
        assert_eq!(steps, 2);
    }
}

#[tokio::test]
async fn a_denied_fork_step_ends_the_question_with_what_it_spent() {
    let f = crate::runner::stand_in::fixture();
    let host = Arc::new(super::stand_in::StandInForks::default());
    host.two_steps
        .store(true, std::sync::atomic::Ordering::Relaxed);
    assert!(f.host.forks.set(host).is_ok());
    let (f, owner, reference) = forkable_with(f, json!(["prefrontal-core"])).await;
    f.runner.set_fork_tools_on(owner.harness(), true);
    let prepared = f
        .call(&owner, ops::SESSION_FORK_PREPARE, json!({}))
        .await
        .unwrap();
    let fork_id = prepared["fork_id"].as_str().unwrap();
    let fake = crate::routing::tests::Fake::new();
    fake.budget_lists
        .lock()
        .unwrap()
        .insert(cortexkit_role_budget::BUDGET_UNPRICED_EXTEND_CAPABILITY.into());
    *fake.answer.lock().unwrap() = Ok(json!({"account":{"account_id":"a","credential_id":"c"},
        "budget_hold":{"hold_id":"fork-hold","expires_at_ms":2000000}}));
    f.runner
        .set_routing(crate::routing::Relay::new(fake.clone()));
    let limit = json!({"scope":"overall", "period":"month", "limit_nanos":80_000,
        "spent_nanos":80_000, "resets_at_ms":2_000_000});
    for (index, verdict) in [
        json!({"decision":"refuse", "limit":limit}),
        json!({"decision":"pending", "limit":limit, "card_id":"card-a"}),
    ]
    .into_iter()
    .enumerate()
    {
        *fake.verdict_reply.lock().unwrap() = Ok(verdict);
        let ask_id = format!("side-{index}");
        let question = json!({"fork_id":fork_id, "ask_id":ask_id, "question":"side",
            "allowed_tools":["test"]});
        let reply = f
            .call(&owner, ops::SESSION_FORK_ASK, question.clone())
            .await
            .unwrap();
        assert_eq!(reply["finish"], "model_error", "{reply}");
        assert_eq!(reply["answer"], "");
        assert_eq!(reply["usage"]["input_tokens"], 8, "{reply}");
        let mut why = json!({"limit":limit});
        if index == 1 {
            why["card_id"] = json!("card-a");
        }
        assert_eq!(
            reply["error"],
            json!({"code":"spend_limit_reached", "detail":why})
        );
        let again = f
            .call(&owner, ops::SESSION_FORK_ASK, question)
            .await
            .unwrap();
        assert_eq!(
            again, reply,
            "the answer is kept, so it isn't asked and paid twice"
        );
        assert!(!f.runner.stopped_at_spending_limit(&reference));
        let ask = f
            .runner
            .store
            .read(&reference, |tx| tx.fork_ask::<AskRecord>(fork_id, &ask_id))
            .unwrap()
            .unwrap();
        assert!(ask.flight.is_none(), "a refused ask no longer has a flight");
        let release = f.runner.store.next_budget_release().unwrap().unwrap();
        assert_eq!(release.hold_id, "fork-hold");
        f.runner
            .store
            .settle_budget_release(&release, true, 1_000)
            .unwrap();
    }
}
