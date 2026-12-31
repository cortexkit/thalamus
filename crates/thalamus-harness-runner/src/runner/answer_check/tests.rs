use super::super::{
    stand_in::{fixture_for, owner, Fixture},
    tests::send,
    Binding, SessionRecord,
};
use super::*;

const REMINDER: &str = "  Answer the person with say.\n";

#[test]
fn answer_check_person_follows_one_sender_succession_in_either_direction() {
    use cortexkit_role_llm_runner::delivery_order::PlanSender;
    let grants: Vec<PlanSender> = serde_json::from_value(json!([
        {"module":"current", "person":true, "succeeds":"earlier"},
        {"module":"next", "succeeds":"current"},
        {"module":"later", "succeeds":"next"}
    ]))
    .unwrap();
    for sender in ["earlier", "current", "next"] {
        assert!(sender_is_person(&grants, sender), "{sender}");
    }
    for sender in ["unlisted", "later"] {
        assert!(!sender_is_person(&grants, sender), "{sender}");
    }
}

#[test]
fn answer_check_gateway_evidence_is_tied_to_the_reply_and_lost_on_restart() {
    let evidence = Evidence::default();
    evidence.0.lock().unwrap().extend([
        RequestEvidence {
            reference: "chat".into(),
            run: "run".into(),
            reply: "old reply".into(),
            users: AnswerCheckRequest::Through {
                first: None,
                last: "old question".into(),
            },
        },
        RequestEvidence {
            reference: "chat".into(),
            run: "run".into(),
            reply: "new reply".into(),
            users: AnswerCheckRequest::Entries(vec!["old question".into(), "new question".into()]),
        },
    ]);
    for harness in [host::CLAUDE_CODE, host::ANTIGRAVITY] {
        // The newer question was stored before the old reply, but the reply's
        // request was built before the newer question arrived.
        let prompt = ("new question", 3);
        let old_reply = ("old reply", 4);
        let new_reply = ("new reply", 5);
        let through = |mid: &str| Ok((mid == "old question").then_some(1));
        assert_eq!(
            evidence
                .reply_saw(harness, "chat", "run", prompt, old_reply, through)
                .unwrap(),
            Some(false),
            "{harness}"
        );
        assert_eq!(
            evidence
                .reply_saw(harness, "chat", "run", prompt, new_reply, through)
                .unwrap(),
            Some(true),
            "{harness}"
        );
        assert_eq!(
            evidence
                .reply_saw(harness, "other chat", "run", prompt, new_reply, through)
                .unwrap(),
            None
        );
        assert_eq!(
            Evidence::default()
                .reply_saw(harness, "chat", "run", prompt, new_reply, through)
                .unwrap(),
            None
        );
    }
}

#[test]
fn answer_check_a_summary_does_not_prove_the_original_was_in_the_request() {
    let evidence = Evidence::default();
    evidence.0.lock().unwrap().extend([
        RequestEvidence {
            reference: "chat".into(),
            run: "run".into(),
            reply: "rendered".into(),
            users: AnswerCheckRequest::Entries(vec!["kept prompt".into()]),
        },
        RequestEvidence {
            reference: "chat".into(),
            run: "run".into(),
            reply: "native".into(),
            users: AnswerCheckRequest::Through {
                first: Some("segment start".into()),
                last: "kept prompt".into(),
            },
        },
    ]);
    let at = |mid: &str| {
        Ok(match mid {
            "segment start" => Some(10),
            "kept prompt" => Some(11),
            _ => None,
        })
    };
    for (harness, reply) in [
        (host::ANTIGRAVITY, "rendered"),
        (host::CLAUDE_CODE, "native"),
    ] {
        assert_eq!(
            evidence
                .reply_saw(
                    harness,
                    "chat",
                    "run",
                    ("replaced prompt", 2),
                    (reply, 12),
                    at
                )
                .unwrap(),
            Some(false)
        );
        assert_eq!(
            evidence
                .reply_saw(harness, "chat", "run", ("kept prompt", 11), (reply, 12), at)
                .unwrap(),
            Some(true)
        );
    }
}

async fn start(f: &Fixture, binding: &Binding, tool: &str) -> (String, String) {
    let (reference, run) = start_before_observe(f, binding, tool).await;
    f.observe(&reference).await;
    (reference, run)
}

async fn start_before_observe(f: &Fixture, binding: &Binding, tool: &str) -> (String, String) {
    let reference = binding.session_ref().unwrap();
    let answer = f
        .call(binding, "session.send", send("A question", "question"))
        .await
        .unwrap();
    let run = answer["run_id"].as_str().unwrap().to_owned();
    f.runner
        .store
        .write(&reference, |tx| {
            let mut session = tx.session::<SessionRecord>()?.unwrap();
            session.answer_check = Some(AnswerCheck::new(tool, REMINDER).unwrap());
            session.senders = serde_json::from_value::<Vec<_>>(json!([
                {"module": delivery::sender(binding).unwrap(), "person": true, "idle_start": true}
            ]))
            .unwrap()
            .into();
            session.registrations = serde_json::from_value(json!([
                {"module_id": "test-tools", "preset": null, "names": ["say"], "dropped": []}
            ]))
            .unwrap();
            tx.put_session(&session, 0)?;
            let mut active = tx.run_state::<RunRecord>(&run)?.unwrap();
            active.answered = Answered::starting(&session);
            tx.put_run_state(&run, &active)
        })
        .unwrap();
    f.handover_finished(&reference).await;
    (reference, run)
}

fn stored_run(f: &Fixture, reference: &str, run: &str) -> RunRecord {
    f.runner
        .store
        .snapshot(reference, |tx| tx.run(run))
        .unwrap()
        .unwrap()
}

fn tool_step(status: &str) -> serde_json::Value {
    json!([{"type":"tool","id":"called-say","name":"say","state":{
        "status":status,"input":{},"content":[{"type":"text","text":"sent"}],"error":"refused"
    }}])
}

fn settle_answer(f: &Fixture, reference: &str, outcome: serde_json::Value) -> String {
    let mid = f
        .host
        .session(|host| host.rows.last().unwrap()["id"].as_str().unwrap().to_owned());
    settle_answer_at(f, reference, &mid, outcome);
    mid
}

fn settle_answer_at(f: &Fixture, reference: &str, mid: &str, outcome: serde_json::Value) {
    use super::super::store::tool_call_records::CallState;
    let key = record_answer_call(f, reference, mid, CallState::Dispatched);
    assert!(f
        .runner
        .settle_tool_call(reference, &key, "test", 1, &outcome)
        .unwrap());
}

fn record_answer_call(
    f: &Fixture,
    reference: &str,
    mid: &str,
    state: super::super::store::tool_call_records::CallState,
) -> String {
    use super::super::store::tool_call_records::ToolCallRecord;
    let key = format!("{mid}/called-say");
    let call = ToolCallRecord {
        call_key: key.clone(),
        tool_call_id: "called-say".into(),
        incarnation: "test".into(),
        provider: "test-tools".into(),
        tool_route: None,
        tool: "say".into(),
        schema_pin: "test".into(),
        args_digest: "test".into(),
        args: None,
        execution_mode: None,
        scope: "{}".into(),
        deadline_at: u64::MAX / 2,
        state,
        outcome: None,
        provider_key: key.clone(),
        dispatches: 1,
        withdrawal: None,
        pre_tool: None,
    };
    assert!(f.runner.record_tool_call(reference, &call).unwrap());
    key
}

#[tokio::test]
async fn answer_check_only_an_end_of_the_models_own_is_reminded() {
    TEST_DECLARATION
        .scope(true, async {
            for (finish, reminded) in [
                ("stop", true),
                ("a-later-reason", true),
                ("length", false),
                ("content-filter", false),
                ("error", false),
            ] {
                let f = fixture_for(host::OPENCODE2);
                let (reference, run) = start(&f, &owner(), "say").await;
                f.host
                    .push(json!({"id": "note", "type": "assistant", "finish": finish,
                    "time": {"created": 100, "completed": 101},
                    "content": [{"type": "text", "text": "A note, no answer"}]}));
                f.host.stop_turn(&f.host.only());
                f.observe(&reference).await;
                let run = stored_run(&f, &reference, &run);
                assert_eq!(run.reminded.is_some(), reminded, "{finish}");
                assert_eq!(run.state == "completed", !reminded, "{finish}");
            }
        })
        .await;
}

#[tokio::test]
async fn answer_check_a_successful_tool_with_closing_text_needs_no_reminder() {
    TEST_DECLARATION
        .scope(true, async {
            let f = fixture_for(host::OPENCODE2);
            let binding = owner();
            let (reference, run) = start(&f, &binding, "say").await;
            f.host.reply(&f.host.only(), tool_step("completed"));
            let mid = settle_answer(
                &f,
                &reference,
                json!({"outcome":"completed","result":{"content":[{"type":"text","text":"sent"}]}}),
            );
            assert!(stored_run(&f, &reference, &run)
                .answered
                .unwrap()
                .replies
                .contains(&mid));
            f.host.answer(&f.host.only(), "Done");
            f.observe(&reference).await;
            let ended = stored_run(&f, &reference, &run);
            assert_eq!(ended.state, "completed");
            assert!(ended.reminded.is_none());
            let next = f
                .call(
                    &binding,
                    "session.send",
                    send("A different question", "question-two"),
                )
                .await
                .unwrap();
            let next_run = next["run_id"].as_str().unwrap();
            assert_ne!(next_run, run);
            f.handover_finished(&reference).await;
            f.observe(&reference).await;
            f.host.answer(&f.host.only(), "A work note");
            f.observe(&reference).await;
            assert!(
                stored_run(&f, &reference, next_run).reminded.is_some(),
                "a previous run's say is not an answer to a new run"
            );
        })
        .await;
}

/// Claude Code and Antigravity store the results of a turn's tools as messages of the user, so the
/// result of `say` stands behind the reply that called it.
#[tokio::test]
async fn answer_check_a_users_message_that_no_send_wrote_asks_nothing() {
    TEST_DECLARATION
        .scope(true, async {
            let f = fixture_for(host::OPENCODE2);
            let (reference, run) = start(&f, &owner(), "say").await;
            f.runner
                .store
                .write(&reference, |tx| {
                    let mut session = tx.session::<SessionRecord>()?.unwrap();
                    session.head = true;
                    tx.put_session(&session, 0)
                })
                .unwrap();
            f.host.reply(&f.host.only(), tool_step("completed"));
            let said = settle_answer(
                &f,
                &reference,
                json!({"outcome":"completed","result":{"content":[{"type":"text","text":"sent"}]}}),
            );
            let at = f.host.session(|host| {
                let said = host.rows.last().unwrap();
                said["time"]["completed"].as_u64().unwrap()
            });
            f.host
                .push(json!({"id": "tool-result", "type": "user", "text": "sent",
                "time": {"created": at - 1}}));
            f.host.answer(&f.host.only(), "Done");
            f.observe(&reference).await;

            let users: Vec<String> = f
                .runner
                .store
                .snapshot(&reference, |tx| {
                    let run = tx.run_state::<RunRecord>(&run)?.unwrap();
                    let rows = tx.run_entry_window(&run.lineage, &run.run_id)?;
                    let own = rows.into_iter().filter(|row| {
                        row.role == "user" && row.run_id.as_ref() == Some(&run.run_id)
                    });
                    Ok(own.map(|row| row.mid).collect())
                })
                .unwrap();
            assert_eq!(users.len(), 2, "{users:?}");
            assert_eq!(users[1], "tool-result");
            let ended = stored_run(&f, &reference, &run);
            assert_eq!(ended.state, "completed");
            assert!(ended.answered.unwrap().replies.contains(&said));
            assert!(ended.reminded.is_none(), "the person has the answer");
        })
        .await;
}

/// A turn can hold hundreds of messages, and a gateway asks before each of its requests.
#[test]
fn answer_check_a_request_looks_up_as_little_in_a_long_turn_as_in_a_short_one() {
    for messages in [2, 2_000] {
        let results: Vec<String> = (0..messages).map(|at| format!("result {at}")).collect();
        let mut request = vec!["not stored yet"];
        request.extend(results.iter().map(String::as_str));
        request.extend(["question", "an earlier turn"]);
        let persons = vec![("question".to_owned(), 7), ("left out".to_owned(), 3)];
        let mut looked = Vec::new();
        let named = carried(request, persons, |mid| {
            looked.push(mid.to_owned());
            Ok(mid != "not stored yet")
        });
        assert_eq!(named.unwrap(), ["not stored yet", "question"]);
        assert_eq!(
            looked,
            ["not stored yet", "result 0"],
            "{messages} messages"
        );
    }
}

#[tokio::test]
async fn answer_check_a_request_names_the_persons_messages_that_it_carries() {
    TEST_DECLARATION
        .scope(true, async {
            let f = fixture_for(host::OPENCODE2);
            let (reference, run) = start(&f, &owner(), "say").await;
            f.host.answer(&f.host.only(), "A work note");
            f.observe(&reference).await;
            let [question, note] = f
                .host
                .session(|host| [0, 1].map(|at| host.rows[at]["id"].as_str().unwrap().to_owned()));
            for (request, expected) in [
                (vec!["new", &note, &question], vec!["new", &question]),
                (vec![&note, "a summary"], vec![]),
            ] {
                let found = f
                    .runner
                    .answer_check_rendered(&reference, &run, request)
                    .unwrap();
                let Some(AnswerCheckRequest::Entries(found)) = found else {
                    panic!("no evidence");
                };
                assert_eq!(found, expected);
            }
        })
        .await;
}

#[tokio::test]
async fn answer_check_a_failed_tool_does_not_skip_the_reminder() {
    TEST_DECLARATION.scope(true, async {
        for outcome in [
            json!({"outcome":"completed","result":{"isError":true,"content":[{"type":"text","text":"failed"}]}}),
            json!({"outcome":"completed","result":{"isError":true,"errorCode":"pre_tool_denied","content":[]}}),
        ] {
            let f = fixture_for(host::OPENCODE2);
            let (reference, run) = start(&f, &owner(), "say").await;
            f.host.reply(&f.host.only(), tool_step("completed"));
            settle_answer(&f, &reference, outcome);
            assert!(stored_run(&f, &reference, &run).answered.unwrap().replies.is_empty());
            f.host.answer(&f.host.only(), "Done");
            f.observe(&reference).await;
            assert!(stored_run(&f, &reference, &run).reminded.is_some());
        }
    })
        .await;
}

#[tokio::test]
async fn answer_check_does_not_remind_a_run_with_a_held_call() {
    use super::super::store::tool_call_records::CallState;
    TEST_DECLARATION
        .scope(true, async {
            let f = fixture_for(host::OPENCODE2);
            let (reference, run) = start(&f, &owner(), "say").await;
            f.host.reply(&f.host.only(), tool_step("completed"));
            let mid = f
                .host
                .session(|host| host.rows.last().unwrap()["id"].as_str().unwrap().to_owned());
            record_answer_call(&f, &reference, &mid, CallState::Held);
            f.host.answer(&f.host.only(), "Done");
            f.observe(&reference).await;
            assert!(stored_run(&f, &reference, &run).reminded.is_none());
        })
        .await;
}

#[tokio::test]
async fn answer_check_leaves_a_failed_run_failed() {
    TEST_DECLARATION.scope(true, async {
        let f = fixture_for(host::OPENCODE2);
        let (reference, id) = start(&f, &owner(), "say").await;
        *f.host.failed_turn.lock().unwrap() = Some(json!({
            "type":"provider.invalid-request","message":"The provider refused the request","status":400
        }));
        f.host.stop_turn(&f.host.only());
        f.observe(&reference).await;
        let failed = stored_run(&f, &reference, &id);
        assert_eq!(failed.state, "error");
        assert!(failed.reminded.is_none());
    }).await;
}

#[tokio::test]
async fn answer_check_without_the_run_member_ends_normally() {
    TEST_DECLARATION
        .scope(true, async {
            let f = fixture_for(host::OPENCODE2);
            let (reference, id) = start(&f, &owner(), "say").await;
            f.runner
                .store
                .write(&reference, |tx| {
                    let mut stored =
                        serde_json::to_value(tx.run_state::<RunRecord>(&id)?.unwrap()).unwrap();
                    assert!(stored.as_object_mut().unwrap().remove("answered").is_some());
                    let old: RunRecord = serde_json::from_value(stored).unwrap();
                    tx.put_run_state(&id, &old)
                })
                .unwrap();
            f.host.answer(&f.host.only(), "Done");
            f.observe(&reference).await;
            let ended = stored_run(&f, &reference, &id);
            assert_eq!(ended.state, "completed");
            assert!(ended.reminded.is_none());
            assert!(ended.answered.is_none());
        })
        .await;
}

#[tokio::test]
async fn answer_check_uses_the_ending_plan_for_the_stored_sender() {
    TEST_DECLARATION.scope(true, async {
        for person in [false, true] {
            let f = fixture_for(host::OPENCODE2);
            let binding = owner();
            let (reference, id) = start(&f, &binding, "say").await;
            f.runner.store.write(&reference, |tx| {
                let mut session = tx.session::<SessionRecord>()?.unwrap();
                session.senders = serde_json::from_value::<Vec<_>>(json!([
                    {"module":"next-sender","succeeds":delivery::sender(&binding).unwrap(),"person":person}
                ])).unwrap().into();
                tx.put_session(&session, 0)
            }).unwrap();
            f.host.answer(&f.host.only(), "Done");
            f.observe(&reference).await;
            assert_eq!(stored_run(&f, &reference, &id).reminded.is_some(), person);
        }
    }).await;
}

#[tokio::test]
async fn answer_check_claude_code_classifies_the_rendered_question_at_the_end() {
    rendered_question_uses_ending_grant(host::CLAUDE_CODE).await;
}

#[tokio::test]
async fn answer_check_antigravity_classifies_the_rendered_question_at_the_end() {
    rendered_question_uses_ending_grant(host::ANTIGRAVITY).await;
}

async fn rendered_question_uses_ending_grant(harness: &'static str) {
    TEST_DECLARATION
        .scope(true, async {
            for (carried, person_at_end) in [(true, true), (true, false), (false, true)] {
                let f = fixture_for(harness);
                let mut binding = owner();
                binding.identity.harness = harness.into();
                *f.host.inbox_next_start.lock().unwrap() = true;
                let (reference, run) = start_before_observe(&f, &binding, "say").await;
                // Land the queued prompt under its real delivery id, but give the stand-in
                // a native entry body rather than its default OpenCode row.
                let native = |row: &mut Value, role, text| {
                    let id = row["id"].clone();
                    let at = row["time"]["created"].clone();
                    *row = match harness {
                        host::CLAUDE_CODE => json!({"id":id,"role":role,
                            "content":[{"type":"text","text":text}]}),
                        host::ANTIGRAVITY => json!({"id":id, "status":3,
                            "role":if role == "user" { "user" } else { "model" },
                            "kind":if role == "user" { "prompt" } else { "model" },
                            "parts":[{"text":text}],"createdAt":at,"finishedAt":at}),
                        _ => unreachable!(),
                    };
                };
                let host_id = f.host.only();
                f.host.answer(&host_id, "");
                let question = {
                    let mut hosts = f.host.sessions.lock().unwrap();
                    let rows = &mut hosts.get_mut(&host_id).unwrap().rows;
                    assert_eq!(rows.len(), 2);
                    rows.remove(0);
                    native(&mut rows[0], "user", "A question");
                    rows[0]["id"].as_str().unwrap().to_owned()
                };
                f.observe(&reference).await;
                let grant = |person| {
                    f.runner
                        .store
                        .write(&reference, |tx| {
                            let mut session = tx.session::<SessionRecord>()?.unwrap();
                            session.senders = serde_json::from_value::<Vec<_>>(json!([
                                {"module":delivery::sender(&binding).unwrap(),"person":person}
                            ]))
                            .unwrap()
                            .into();
                            tx.put_session(&session, 0)
                        })
                        .unwrap();
                };
                grant(!person_at_end);
                assert!(
                    f.runner
                        .store
                        .snapshot(&reference, |tx| {
                            let run = tx.run_state::<RunRecord>(&run)?.unwrap();
                            Ok(tx.entry_ordinal(&run.lineage, &question)?.is_some())
                        })
                        .unwrap(),
                    "the question is already stored before rendering"
                );
                let request = if carried {
                    question.as_str()
                } else {
                    "summary"
                };
                let evidence = f
                    .runner
                    .answer_check_rendered(&reference, &run, [request])
                    .unwrap()
                    .expect("a compacted request has rendered entries");
                let AnswerCheckRequest::Entries(ids) = &evidence else {
                    panic!("a compacted request needs exact entry ids");
                };
                assert_eq!(ids.contains(&question), carried, "rendered IDs: {ids:?}");

                grant(person_at_end);
                f.host.answer(&host_id, "Done without using say");
                let reply = {
                    let mut hosts = f.host.sessions.lock().unwrap();
                    let row = hosts.get_mut(&host_id).unwrap().rows.last_mut().unwrap();
                    native(row, "assistant", "Done without using say");
                    row["id"].as_str().unwrap().to_owned()
                };
                f.runner
                    .answer_check_reply(&reference, &run, &reply, evidence);
                f.host.completes_turns.store(true, std::sync::atomic::Ordering::SeqCst);
                f.observe(&reference).await;
                let stored = stored_run(&f, &reference, &run);
                assert_eq!(
                    stored.reminded.is_some(),
                    carried && person_at_end,
                    "carried: {carried}, person at end: {person_at_end}, run state: {}, error: {:?}",
                    stored.state, stored.error,
                );
            }
        })
        .await;
}

#[tokio::test]
async fn answer_check_does_not_repeat_an_answer_with_unknown_outcome() {
    TEST_DECLARATION
        .scope(true, async {
            let f = fixture_for(host::OPENCODE2);
            let (reference, id) = start(&f, &owner(), "say").await;
            f.host.reply(&f.host.only(), tool_step("completed"));
            let mid = settle_answer(&f, &reference, json!({"outcome":"outcome_unknown"}));
            assert!(stored_run(&f, &reference, &id).answered.is_none());
            f.runner
                .tombstone_tool_calls(&reference, &[format!("{mid}/called-say")])
                .unwrap();
            f.host.answer(&f.host.only(), "Done");
            f.observe(&reference).await;
            let ended = stored_run(&f, &reference, &id);
            assert_eq!(ended.state, "completed");
            assert!(ended.reminded.is_none());
        })
        .await;
}

#[tokio::test]
async fn answer_check_at_end_reads_no_call_bodies_in_small_or_large_runs() {
    use super::super::tests_sweep_cost::{measure_visits, visit_cost};
    TEST_DECLARATION.scope(true, async {
        for calls in [20, 2_000] {
            let f = fixture_for(host::OPENCODE2);
            let (reference, id) = start(&f, &owner(), "say").await;
            let mut active = stored_run(&f, &reference, &id);
            let answered = active.answered.take().unwrap();
            f.runner.store.write(&reference, |tx| tx.put_run_state(&id, &active)).unwrap();
            f.host.answer(&f.host.only(), "Done");
            f.observe(&reference).await;
            let mut ended = stored_run(&f, &reference, &id);
            assert_eq!(ended.state, "completed");
            ended.answered = Some(answered);
            let session = f.runner.store.write(&reference, |tx| {
                tx.tx.execute("WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<?3)
                 INSERT INTO harness_runner_call(session_ref,run_id,slot,native_mid,position,tool_call_id,outcome,record)
                 SELECT ?1,?2,i,'reply',i,'call-'||i,'succeeded',json_object('name','other','arguments',json('{}')) FROM n", (&reference, &id, calls))?;
                Ok(tx.session::<SessionRecord>()?.unwrap())
            }).unwrap();
            let cost = measure_visits(BTreeSet::from([reference.clone()]), async {
                let _cost = visit_cost(&reference);
                let reminder = f.runner.check_answer(&reference, &session, &mut ended, &[], host::HostState::Idle, false, 1).unwrap();
                assert!(reminder.is_some());
            }).await;
            assert_eq!(cost.count_of("run window rows with bodies"), 0, "{calls} calls");
        }
    }).await;
}

#[tokio::test]
async fn answer_check_spending_refusal_finishes_at_the_original_end() {
    use super::super::spend_check::{BudgetDenial, Question, SpendPause, Stop, VerdictPause};
    use cortexkit_role_budget::{Kind, SpendLimitReached, VerdictRequest};

    TEST_DECLARATION
        .scope(true, async {
            let f = fixture_for(host::OPENCODE2);
            let (reference, run) = start(&f, &owner(), "say").await;
            f.host.answer(&f.host.only(), "A work note");
            f.observe(&reference).await;
            let mut current = stored_run(&f, &reference, &run);
            let at = current.reminded.as_ref().unwrap().at;
            let pause = SpendPause::Verdict(VerdictPause {
                ordinal: 2,
                plugin_request_id: None,
                question: Question::Priced(VerdictRequest::new("answer-check", Kind::Model, 1)),
                spend_limit: SpendLimitReached::new(
                    serde_json::from_value(json!({
                        "scope":"overall", "period":"month", "limit_nanos":80_000,
                        "spent_nanos":80_000, "resets_at_ms":2_000_000
                    }))
                    .unwrap(),
                ),
                budget_verdict: BudgetDenial::Refuse,
                owner: None,
            });
            let result = f
                .runner
                .store
                .write(&reference, |tx| {
                    f.runner.record_spend_denial_in(tx, &mut current, pause)
                })
                .unwrap();
            assert!(matches!(result, Stop::RunEnded));
            let ended = stored_run(&f, &reference, &run);
            assert_eq!(ended.state, "completed");
            assert_eq!(ended.ended_at, Some(at));
            assert!(ended.restart.is_none());
            assert!(ended.error.is_none());
        })
        .await;
}

#[tokio::test]
async fn answer_check_a_refused_delivery_leaves_no_chat_message_and_no_retry() {
    use std::sync::atomic::Ordering;
    TEST_DECLARATION
        .scope(true, async {
            let mut f = fixture_for(host::OPENCODE2);
            let (reference, id) = start(&f, &owner(), "say").await;
            f.host.refuse_deliveries.store(true, Ordering::SeqCst);
            f.host.answer(&f.host.only(), "Done");
            f.observe(&reference).await;
            f.observe(&reference).await;
            let ended = stored_run(&f, &reference, &id);
            assert_eq!(ended.state, "completed");
            let reminder = ended.reminded.unwrap();
            let send = f
                .runner
                .store
                .snapshot(&reference, |tx| tx.send::<SendRecord>(&reminder.send_id))
                .unwrap()
                .unwrap();
            assert!(send.not_delivered.is_some(), "{send:?}");
            assert!(f.host.session(|host| host
                .rows
                .iter()
                .all(|row| !row.to_string().contains(REMINDER.trim()))));
            let rows = f.host.session(|host| host.rows.len());
            f.host.refuse_deliveries.store(false, Ordering::SeqCst);
            f.restart();
            f.observe(&reference).await;
            assert_eq!(f.host.session(|host| host.rows.len()), rows);
            assert_eq!(
                stored_run(&f, &reference, &id).reminded.unwrap().send_id,
                reminder.send_id
            );
        })
        .await;
}

#[tokio::test]
async fn answer_check_restart_completes_an_already_refused_reminder_step() {
    TEST_DECLARATION
        .scope(true, async {
            let mut f = fixture_for(host::OPENCODE2);
            let (reference, id) = start(&f, &owner(), "say").await;
            f.host.answer(&f.host.only(), "Done");
            f.observe(&reference).await;
            let reminded = stored_run(&f, &reference, &id);
            let original_end = reminded.reminded.unwrap().at;
            assert!(f
                .runner
                .record_step_refusal(&reference, "account_unavailable")
                .unwrap());
            f.host.stop_turn(&f.host.only());
            f.restart();
            f.runner
                .store
                .write(&reference, |tx| {
                    let mut run = tx.run_state::<RunRecord>(&id)?.unwrap();
                    f.runner
                        .seal_restart_cut(tx, &mut run, original_end + 1, "host_exited")
                })
                .unwrap();
            let ended = stored_run(&f, &reference, &id);
            assert_eq!(ended.state, "completed");
            assert_eq!(ended.ended_at, Some(original_end));
            assert!(ended.restart.is_none());
            assert!(ended.error.is_none());
        })
        .await;
}

#[tokio::test]
async fn answer_check_output_restores_ordinary_retry_waits() {
    use super::super::host_retry::{RetryScheduled, RetryTime};
    use cortexkit_role_llm_runner::run::RunReason;
    TEST_DECLARATION
        .scope(true, async {
            let f = fixture_for(host::OPENCODE2);
            let (reference, id) = start(&f, &owner(), "say").await;
            f.host.answer(&f.host.only(), "Done");
            f.observe(&reference).await;
            f.runner
                .store
                .write(&reference, |tx| {
                    let mut run = tx.run_state::<RunRecord>(&id)?.unwrap();
                    let ordinal = run.reminded.as_ref().unwrap().after_reply + 1;
                    let rows = super::super::read::parse_indexed(vec![(
                        "reply".into(),
                        serde_json::value::to_raw_value(&json!({
                            "id":"reply","type":"assistant","time":{"created":1,"completed":2},
                            "content":[{"type":"text","text":"Some output"}]
                        }))
                        .unwrap(),
                    )]);
                    note_output(
                        std::slice::from_mut(&mut run),
                        &mut BTreeSet::new(),
                        &id,
                        ordinal,
                        &rows,
                    );
                    assert!(run.reminded.as_ref().unwrap().output);
                    tx.put_run_state(&id, &run)
                })
                .unwrap();
            f.runner.host_retry_scheduled(
                &reference,
                RetryScheduled {
                    when: RetryTime::After(2_000),
                    attempt: 1,
                    reason: RunReason::ProviderRetry,
                    status: None,
                },
            );
            assert!(f.runner.run_wait(&reference, &id).1.is_some());
            assert!(!stored_run(&f, &reference, &id).retry_stop_pending());
            assert_eq!(f.host.session(|host| host.interrupts), 0);
        })
        .await;
}

#[tokio::test]
async fn answer_check_waits_for_the_host_to_abort_its_native_retry_before_ending() {
    use super::super::host_retry::{RetryScheduled, RetryTime};
    use cortexkit_role_llm_runner::run::RunReason;
    TEST_DECLARATION
        .scope(true, async {
            let f = fixture_for(host::OPENCODE2);
            let (reference, id) = start(&f, &owner(), "say").await;
            f.host.answer(&f.host.only(), "Done");
            f.observe(&reference).await;
            f.observe(&reference).await;
            let retry = |ms| RetryScheduled {
                when: RetryTime::After(ms),
                attempt: 1,
                reason: RunReason::ProviderRetry,
                status: None,
            };
            f.runner.host_retry_scheduled(&reference, retry(999));
            assert!(!stored_run(&f, &reference, &id).retry_stop_pending());
            let (enter, entered) = tokio::sync::oneshot::channel();
            let (allow, resume) = tokio::sync::oneshot::channel();
            *f.host.pause_next_interrupt.lock().unwrap() = Some((enter, resume));
            f.runner.host_retry_scheduled(&reference, retry(1_000));
            assert!(stored_run(&f, &reference, &id).retry_stop_pending());
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                tokio::join!(f.observe(&reference), async {
                    entered.await.unwrap();
                    let active = stored_run(&f, &reference, &id);
                    assert_eq!(active.state, "active");
                    assert!(active.ended_at.is_none());
                    assert!(f.host.session(|host| host.busy));
                    allow.send(()).unwrap();
                });
            })
            .await
            .expect("the host did not receive the retry abort");
            f.observe(&reference).await;
            assert_eq!(stored_run(&f, &reference, &id).state, "completed");
            assert_eq!(
                f.host.session(|host| (host.busy, host.interrupts)),
                (false, 1)
            );
        })
        .await;
}

#[tokio::test]
async fn answer_check_the_older_reply_did_not_answer_a_steer_and_restart_keeps_one_reminder() {
    TEST_DECLARATION
        .scope(true, async {
            let mut f = fixture_for(host::OPENCODE2);
            let binding = owner();
            let (reference, run) = start(&f, &binding, "say").await;
            *f.host.inbox_next_steer.lock().unwrap() = true;
            let steer = f
                .call(
                    &binding,
                    "session.send",
                    json!({
                        "send_id":"steer","prompt":"The question changed","delivery":"steer"
                    }),
                )
                .await
                .unwrap();
            assert_eq!(steer["run_id"], run);
            f.handover_finished(&reference).await;
            f.host.reply(&f.host.only(), tool_step("completed"));
            let old = f.host.session(|host| {
                host.rows
                    .iter()
                    .rev()
                    .find(|row| row["type"] == "assistant")
                    .unwrap()["id"]
                    .as_str()
                    .unwrap()
                    .to_owned()
            });
            settle_answer_at(
                &f,
                &reference,
                &old,
                json!({"outcome":"completed","result":{"content":[{"type":"text","text":"sent"}]}}),
            );
            f.observe(&reference).await;
            assert!(stored_run(&f, &reference, &run).reminded.is_none());

            f.host
                .answer(&f.host.only(), "A work note for the new question");
            f.observe(&reference).await;
            let reminder = stored_run(&f, &reference, &run).reminded.unwrap().send_id;
            f.restart();
            f.observe(&reference).await;
            f.restart();
            f.observe(&reference).await;
            f.host.answer(&f.host.only(), "Done without a second check");
            f.observe(&reference).await;
            let ended = stored_run(&f, &reference, &run);
            assert_eq!(ended.state, "completed");
            assert_eq!(ended.reminded.unwrap().send_id, reminder);
            assert_eq!(ended.steers.iter().filter(|id| **id == reminder).count(), 1);
        })
        .await;
}

#[tokio::test]
async fn answer_check_sends_the_exact_text_once_in_the_same_run() {
    TEST_DECLARATION
        .scope(true, async {
            let f = fixture_for(host::OPENCODE2);
            let binding = owner();
            let (reference, run) = start(&f, &binding, "say").await;
            f.host.answer(&f.host.only(), "A work note");
            f.observe(&reference).await;
            let reminded = stored_run(&f, &reference, &run);
            assert_eq!(reminded.state, "active");
            assert!(reminded.ended_at.is_none());
            let send_id = reminded.reminded.unwrap().send_id;
            let reminder: SendRecord = f
                .runner
                .store
                .snapshot(&reference, |tx| tx.send(&send_id))
                .unwrap()
                .unwrap();
            assert!(reminder.sender.is_none());
            assert_eq!(reminder.run_id, run);
            f.observe(&reference).await;
            f.host.answer(&f.host.only(), "Done");
            f.observe(&reference).await;
            let ended = stored_run(&f, &reference, &run);
            assert_eq!(ended.state, "completed");
            assert_eq!(ended.steers, [send_id]);
            let result = f
                .call(&binding, "run.result", json!({"run_id": run}))
                .await
                .unwrap();
            assert_eq!(result["final_message"]["text"], "Done", "{result}");
            let read = f
                .call(
                    &binding,
                    "session.read",
                    json!({"from_ordinal": 1, "include_display_facts": true}),
                )
                .await
                .unwrap();
            let row = read["messages"]
                .as_array()
                .unwrap()
                .iter()
                .find(|row| row["message"]["text"] == REMINDER)
                .expect("the reminder is stored as text");
            assert_eq!(row["run"]["run_id"], run);
            assert!(row.get("sender").is_none());
            assert!(
                row["host_parts"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|part| part["host_code"] == "answer_check"),
                "{row}"
            );
            // The rows that apps show.
            let shown = f
                .call(&binding, "session.history", json!({"form": "display"}))
                .await
                .unwrap();
            let row = shown["messages"]
                .as_array()
                .unwrap()
                .iter()
                .find(|entry| entry["row"]["text"] == REMINDER)
                .expect("the reminder has a row");
            let part = &row["row"]["parts"][0];
            assert_eq!(part["host"], true, "{row}");
            assert_eq!(part["host_code"], "answer_check", "{row}");
        })
        .await;
}

#[tokio::test]
async fn answer_check_ignores_a_tool_the_plan_does_not_offer() {
    TEST_DECLARATION
        .scope(true, async {
            let f = fixture_for(host::OPENCODE2);
            let (reference, run) = start(&f, &owner(), "not-offered").await;
            f.host.answer(&f.host.only(), "Done");
            f.observe(&reference).await;
            let ended = stored_run(&f, &reference, &run);
            assert_eq!(ended.state, "completed");
            assert!(ended.reminded.is_none());
        })
        .await;
}

#[tokio::test]
async fn answer_check_an_undeclared_member_is_refused_before_admission() {
    let f = fixture_for(host::OPENCODE2);
    let binding = owner();
    let mut params = send("A question", "question");
    params["plan"] = super::super::tests::worker_plan();
    params["plan"]["answer_check"] = json!({"tool":"say","text":REMINDER});
    let refusal = TEST_DECLARATION
        .scope(false, f.call(&binding, "session.send", params))
        .await
        .unwrap_err();
    assert_eq!(refusal.code, "invalid_params");
    assert_eq!(refusal.detail, Some(json!({"field":"plan.answer_check"})));
    assert!(f
        .runner
        .session(&binding.session_ref().unwrap())
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn answer_check_does_not_spend_a_step_after_the_run_reached_its_limit() {
    TEST_DECLARATION
        .scope(true, async {
            let f = fixture_for(host::OPENCODE2);
            let (reference, run) = start(&f, &owner(), "say").await;
            f.runner
                .store
                .write(&reference, |tx| {
                    let mut session = tx.session::<SessionRecord>()?.unwrap();
                    session.frozen = json!({"stop_when":{"max_steps":1}})
                        .as_object()
                        .unwrap()
                        .clone()
                        .into();
                    tx.put_session(&session, 0)
                })
                .unwrap();
            f.host.answer(&f.host.only(), "A work note");
            f.observe(&reference).await;
            let ended = stored_run(&f, &reference, &run);
            assert_eq!(ended.state, "completed");
            assert!(ended.reminded.is_none());
        })
        .await;
}

#[tokio::test]
async fn answer_check_does_not_change_structured_or_stopped_runs() {
    use cortexkit_role_llm_runner::structured_output::{Mode, StructuredOutput};

    TEST_DECLARATION
        .scope(true, async {
            for structured in [false, true] {
                let f = fixture_for(host::OPENCODE2);
                let (reference, id) = start(&f, &owner(), "say").await;
                f.runner
                    .store
                    .write(&reference, |tx| {
                        let mut run: RunRecord = tx.run_state(&id)?.unwrap();
                        if structured {
                            run.structured_request = Some(
                                super::super::structured::Frozen::new(&StructuredOutput::new(
                                    Mode::FinalText,
                                    json!({"type":"object"}),
                                ))
                                .unwrap(),
                            );
                        } else {
                            run.cancel_requested = true;
                        }
                        tx.put_run_state(&id, &run)
                    })
                    .unwrap();
                f.host.answer(
                    &f.host.only(),
                    if structured { "{}" } else { "A work note" },
                );
                f.observe(&reference).await;
                let ended = stored_run(&f, &reference, &id);
                assert!(ended.terminal(), "{}", ended.state);
                assert!(ended.reminded.is_none());
            }
        })
        .await;
}
