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
        base: Served {
            surface: json!({}),
            digest: "0".repeat(64),
            parts: json!({}),
            newest: None,
            marker: None,
            model: json!({}),
        },
        account: None,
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

/// A served report becomes the head's served request only for the newest step answer it
/// names; a report for an older answer, or one whose digest isn't a SHA-256, is dropped.
/// What a fork rebuilds from leaves out the answer's number and its install offer.
#[test]
fn a_served_report_pairs_only_with_the_newest_step_answer() {
    let forks = Forks::default();
    let mut first = json!({"managed": true, "system_text": "s", "tools": [], "install": true});
    forks.answered("ses_h", &mut first);
    let mut second = json!({"managed": true, "system_text": "s2", "tools": []});
    forks.answered("ses_h", &mut second);
    let digest = "a".repeat(64);
    let report = |serve: &Value| {
        json!({"serve_id": serve, "digest": digest, "newest": "msg_1", "marker": null,
            "model": {"providerID": "probe", "id": "probe"}})
    };
    forks.served("ses_h", &report(&first["serve_id"]));
    assert!(forks.served_request("ses_h").is_none(), "an older answer");
    forks.served(
        "ses_h",
        &json!({"serve_id": second["serve_id"], "digest": "short"}),
    );
    assert!(forks.served_request("ses_h").is_none(), "not a digest");
    forks.served("ses_h", &report(&second["serve_id"]));
    let served = forks.served_request("ses_h").unwrap();
    assert_eq!(served.digest, digest);
    assert_eq!(served.newest.as_deref(), Some("msg_1"));
    assert_eq!(served.marker, None);
    assert_eq!(
        served.surface,
        json!({"managed": true, "system_text": "s2", "tools": []})
    );
}

/// A head that sends a request the module didn't answer has no served request any more:
/// the one the module last answered is older than the head's newest. A report for that
/// older answer arriving afterwards doesn't bring it back, and the next answered request
/// is the served one again.
#[test]
fn a_request_sent_without_asking_drops_the_served_request() {
    let forks = Forks::default();
    let digest = "b".repeat(64);
    let report = |serve: &Value| {
        json!({"serve_id": serve, "digest": digest, "newest": "msg_1", "marker": null,
            "model": {"providerID": "probe", "id": "probe"}})
    };
    let mut first = json!({"managed": true, "system_text": "s", "tools": []});
    forks.answered("ses_h", &mut first);
    forks.served("ses_h", &report(&first["serve_id"]));
    assert!(forks.served_request("ses_h").is_some());
    // Another head is untouched by this one's request.
    let mut other = json!({"managed": true, "system_text": "o", "tools": []});
    forks.answered("ses_other", &mut other);
    forks.served("ses_other", &report(&other["serve_id"]));

    forks.sent_unanswered("ses_h");
    assert!(forks.served_request("ses_h").is_none());
    assert!(forks.served_request("ses_other").is_some());
    forks.served("ses_h", &report(&first["serve_id"]));
    assert!(
        forks.served_request("ses_h").is_none(),
        "a late report for the older answer"
    );

    let mut next = json!({"managed": true, "system_text": "s", "tools": []});
    forks.answered("ses_h", &mut next);
    forks.served("ses_h", &report(&next["serve_id"]));
    assert!(forks.served_request("ses_h").is_some());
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
/// declare forks (Pi) any value is accepted, uninterpreted, and kept verbatim in the
/// plan's identity, which `plan_drift` and adoption compare. On OpenCode 2, which
/// declares the group, a malformed value is refused at dispatch as
/// `invalid_params {field: "plan.fork_callers"}` with nothing written, and a valid one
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
            PlanSpec::decode(object, false, GROUPS_PI).is_ok(),
            "Pi keeps {malformed} uninterpreted"
        );
        assert_eq!(fork_answer::check_plan(object, GROUPS_PI), Ok(()));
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

fn indexed_fork_base(
    newest: Option<&str>,
    rows: &[(&str, &str, &str)],
) -> (crate::runner::stand_in::Fixture, Served) {
    use crate::runner::store::entries::{EntryInput, SourceCheckpoint};
    let f = crate::runner::stand_in::fixture();
    let reference = crate::runner::stand_in::owner().session_ref().unwrap();
    f.runner
        .store
        .write(&reference, |tx| {
            tx.create_lineage("fork-base")?;
            for &(mid, role, origin) in rows {
                let raw = json!({"id":mid, "type":role, "content":[{"type":"text", "text":mid}]})
                    .to_string();
                tx.append_entries(
                    "fork-base",
                    &[EntryInput {
                        mid,
                        raw: &raw,
                        written_at: 1,
                        role,
                        parent_mid: None,
                        origin,
                        host_semantic_digest: "semantic",
                        entry_digest: "content",
                        run_id: None,
                        delivered_as: None,
                        anchor_mid: None,
                        tag_rendered: false,
                    }],
                    SourceCheckpoint::default(),
                )?;
            }
            Ok(())
        })
        .unwrap();
    let base = Served {
        surface: json!({}),
        digest: "a".repeat(64),
        parts: json!({}),
        newest: newest.map(str::to_owned),
        marker: None,
        model: json!({}),
    };
    (f, base)
}

#[test]
fn fork_base_is_current_with_no_reply_or_its_own_reply() {
    for replies in 0..=1 {
        let mut rows = vec![
            ("older-reply", "assistant", "host"),
            ("base", "user", "host"),
        ];
        if replies == 1 {
            rows.push(("own-reply", "assistant", "host"));
        }
        let (f, base) = indexed_fork_base(Some("base"), &rows);
        f.runner
            .fork_base_is_newest(
                &crate::runner::stand_in::owner().session_ref().unwrap(),
                "fork-base",
                &base,
            )
            .unwrap();
    }
}

#[test]
fn fork_base_with_two_later_model_replies_is_unavailable() {
    let (f, base) = indexed_fork_base(
        Some("base"),
        &[
            ("base", "user", "host"),
            ("own-reply", "assistant", "host"),
            ("later-reply", "assistant", "host"),
        ],
    );
    let refusal = f
        .runner
        .fork_base_is_newest(
            &crate::runner::stand_in::owner().session_ref().unwrap(),
            "fork-base",
            &base,
        )
        .unwrap_err();
    assert_eq!(refusal.code, errors::FORK_BASE_UNAVAILABLE);
    assert_eq!(
        refusal.message,
        "the head's newest model request isn't the one the module last answered"
    );
}

#[test]
fn fork_base_whose_newest_message_is_missing_is_unavailable() {
    let (f, base) = indexed_fork_base(Some("missing"), &[("other", "user", "host")]);
    let refusal = f
        .runner
        .fork_base_is_newest(
            &crate::runner::stand_in::owner().session_ref().unwrap(),
            "fork-base",
            &base,
        )
        .unwrap_err();
    assert_eq!(refusal.code, errors::FORK_BASE_UNAVAILABLE);
    assert_eq!(
        refusal.message,
        "the head no longer holds its served request's newest message"
    );
}

#[test]
fn fork_base_ignores_runner_entries_and_user_messages_after_its_newest() {
    for replies in 0..=1 {
        let mut rows = vec![
            ("base", "user", "host"),
            ("runner-1", "assistant", "runner"),
            ("runner-2", "assistant", "runner"),
            ("user-1", "user", "host"),
            ("user-2", "user", "host"),
        ];
        if replies == 1 {
            rows.push(("own-reply", "assistant", "host"));
        }
        let (f, base) = indexed_fork_base(Some("base"), &rows);
        f.runner
            .fork_base_is_newest(
                &crate::runner::stand_in::owner().session_ref().unwrap(),
                "fork-base",
                &base,
            )
            .unwrap();
    }
}

#[test]
fn fork_base_without_a_newest_message_counts_replies_from_the_start() {
    for replies in 0..=2 {
        let rows: Vec<_> = [
            ("reply-1", "assistant", "host"),
            ("reply-2", "assistant", "host"),
        ]
        .into_iter()
        .take(replies)
        .collect();
        let (f, base) = indexed_fork_base(None, &rows);
        let result = f.runner.fork_base_is_newest(
            &crate::runner::stand_in::owner().session_ref().unwrap(),
            "fork-base",
            &base,
        );
        if replies < 2 {
            result.unwrap();
        } else {
            assert_eq!(result.unwrap_err().code, errors::FORK_BASE_UNAVAILABLE);
        }
    }
}

/// A fork child whose delete fails is tried again only after a wait that starts at two
/// seconds and doubles with each failure up to five minutes, never every second; its
/// failure is worth a log line the first time and whenever the reason changes. A delete
/// that succeeds forgets the failures and says how many there were.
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
