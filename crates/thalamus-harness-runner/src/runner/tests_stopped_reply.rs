//! Dropping a stopped run's unfinished reply ([`super::stopped_reply`]) on the stand-in
//! host: what stays of it, when it isn't dropped, and that its step is counted as it was
//! when versions before the rule stored the reply.
use super::*;
use crate::bridge::shim_v4::{Batch, EventBatch, Message, StepEnding, StepFacts, StepTiming};
use crate::runner::stand_in::{fixture, fixture_for_harness_move, owner, Fixture};
use crate::runner::store::entries::{EntryInput, SourceCheckpoint};
use crate::runner::store::tool_call_records::{CallState, ToolCallRecord};
use crate::runner::store::truncate::{CutOutcome, LineCut};
use crate::runner::tests::send;
use crate::runner::window_ingest::{PartOfRead, ReadSoFar, Then};
use crate::session_events::{Publisher, STEP_FINISHED};
use std::sync::Arc;

const REPLY: &str = "m_half";

fn message(mid: &str, body: &Value) -> Message {
    Message {
        mid: mid.into(),
        live: false,
        point_read: false,
        tag_rendered: None,
        digest: store::transcript::digest(body),
        edit: None,
        tags: Vec::new(),
        message: body.clone(),
    }
}

/// A session with one active run whose prompt is stored: the fixture, its reference, the
/// run, and the publisher its step events go to.
struct Rig {
    f: Fixture,
    key: String,
    run: String,
    publisher: Arc<Publisher>,
}

impl Rig {
    async fn start() -> Self {
        Self::on(fixture()).await
    }

    async fn on(f: Fixture) -> Self {
        let publisher = Publisher::open(f.store.clone(), &crate::session_events::Unreported);
        let publisher = publisher.unwrap();
        f.runner.set_step_publisher(publisher.clone());
        let key = owner().session_ref().unwrap();
        let sent = f.call(&owner(), "session.send", send("hello", "a")).await;
        let run = sent.unwrap()["run_id"].as_str().unwrap().to_owned();
        f.handover_finished(&key).await;
        f.observe(&key).await;
        Self {
            f,
            key,
            run,
            publisher,
        }
    }

    fn line(&self) -> String {
        self.f.runner.session(&self.key).unwrap().unwrap().lineage
    }

    fn end(&self) -> u64 {
        let line = self.line();
        self.f
            .runner
            .store
            .read(&self.key, |tx| Ok(tx.entry_catalog(&line)?.end))
            .unwrap()
    }

    fn change_run(&self, change: impl FnOnce(&mut RunRecord)) {
        self.f
            .runner
            .store
            .write(&self.key, |tx| {
                let mut run: RunRecord = tx.run_state(&self.run)?.unwrap();
                change(&mut run);
                tx.put_run_state(&self.run, &run)
            })
            .unwrap();
    }

    fn stop(&self) {
        self.change_run(|run| run.cancel_requested = true);
    }

    /// Hand a call of reply `mid` to its tool.
    fn hand_out(&self, mid: &str) {
        let key = format!("{mid}/call_1");
        let call = ToolCallRecord {
            tool_route: None,
            call_key: key.clone(),
            tool_call_id: "call_1".into(),
            incarnation: "this-instance".into(),
            provider: "aft".into(),
            tool: "bash".into(),
            schema_pin: "pin".into(),
            args_digest: "digest".into(),
            args: None,
            execution_mode: Some("mutating".into()),
            scope: "{}".into(),
            deadline_at: u64::MAX / 2,
            state: CallState::Dispatched,
            outcome: None,
            provider_key: key,
            dispatches: 1,
            withdrawal: None,
            pre_tool: None,
        };
        let recorded = self
            .f
            .runner
            .record_new_tool_call(&self.key, &call, Some(mid), None, None)
            .unwrap();
        assert!(matches!(recorded, NewCall::Recorded(_)));
    }

    /// Store `body` as the harness's message `mid`, without a look at the runs.
    async fn store(&self, mid: &str, body: &Value, facts: Option<StepFacts>) {
        let steps = facts.into_iter().map(|facts| crate::bridge::shim_v4::Step {
            step_facts: vec![facts],
            ..Default::default()
        });
        let batch = Batch {
            historical: false,
            lineage: self.line(),
            base: None,
            messages: vec![message(mid, body)],
            steps: steps.collect(),
            refusal: None,
        };
        let mark = self.f.runner.dispatch_mark();
        self.f
            .runner
            .batch_of_read(
                &self.key,
                batch,
                mark,
                PartOfRead {
                    order: None,
                    so_far: &ReadSoFar::default(),
                    then: Then::MoreOfTheTurn,
                },
            )
            .await
            .unwrap();
    }

    async fn drop_reply(
        &self,
        mid: &str,
        body: &Value,
        facts: Option<StepFacts>,
        ids: &[&str],
    ) -> bool {
        let line = self.line();
        let reply = StoppedReply {
            lineage: &line,
            message: message(mid, body),
            facts,
            run: None,
            ids: ids.iter().map(|id| (*id).to_owned()).collect(),
        };
        let mark = self.f.runner.dispatch_mark();
        self.f
            .runner
            .drop_stopped_reply(&self.key, reply, mark)
            .await
            .unwrap()
    }

    fn run_facts(&self) -> store::projections::RunFacts {
        let line = self.line();
        self.f
            .runner
            .store
            .read(&self.key, |tx| tx.run_facts(&line, &self.run))
            .unwrap()
            .unwrap()
    }

    /// What the runner tells of the run's spend: its totals, the session's, each
    /// stopped-step record and each step event.
    async fn spend(&self) -> Value {
        let facts = self.run_facts();
        let session = self
            .f
            .runner
            .store
            .read(&self.key, |tx| tx.session_usage())
            .unwrap();
        let records: Vec<Value> = self
            .f
            .store
            .with_read(|conn| {
                conn.prepare(
                    "SELECT mid,run_id,request_id,response_id,step_ref,facts
                     FROM harness_runner_stopped_step ORDER BY mid",
                )?
                .query_map([], |row| {
                    let mut facts: Value = serde_json::from_str(&row.get::<_, String>(5)?).unwrap();
                    // Only a dropped reply's record says so, for its run's totals. One whose
                    // host reported every count is there for those alone.
                    let dropped = facts.as_object_mut().unwrap().remove("dropped");
                    if dropped.is_some_and(|dropped| dropped["reported"] == true) {
                        return Ok(Value::Null);
                    }
                    let text = |at| row.get::<_, Option<String>>(at);
                    Ok(json!([
                        text(0)?,
                        text(1)?,
                        text(2)?,
                        text(3)?,
                        text(4)?,
                        facts
                    ]))
                })?
                .filter(|record| !matches!(record, Ok(Value::Null)))
                .collect()
            })
            .unwrap();
        let events: Vec<Value> = self
            .publisher
            .pending_for_test(0)
            .await
            .iter()
            .filter(|notice| notice.event_name == STEP_FINISHED)
            .map(|notice| serde_json::from_str(&notice.body).unwrap())
            .collect();
        let status = self
            .f
            .call(&owner(), "run.status", json!({"run_id": self.run}))
            .await
            .map(|status| status["usage"].clone());
        json!({"run": facts.usage, "completed_steps": facts.completed_steps,
            "finish": facts.final_finish, "answer": facts.final_assistant, "session": session,
            "records": records, "events": events, "status": status.ok()})
    }
}

/// One harness's rows: a finished reply, and the stopped one with what its host knows of it.
struct Rows {
    harness: &'static str,
    finished: Value,
    finished_facts: Option<StepFacts>,
    stopped: Value,
    facts: Option<StepFacts>,
    /// Every id the harness keeps a part of the stopped reply under.
    ids: Vec<&'static str>,
    events: usize,
}

fn timing(at: u64, ending: StepEnding) -> Option<StepTiming> {
    Some(StepTiming {
        started_at_ms: at,
        finished_at_ms: at + 20,
        ending,
    })
}

fn rows() -> Vec<Rows> {
    let opencode = |id: &str, error: Value, tokens: Value| {
        let mut row = json!({"id": id, "type": "assistant",
            "time": {"created": 2_000, "firstToken": 2_050, "streamed": 2_300, "completed": 2_400},
            "finish": if error.is_null() { "tool-calls" } else { "error" },
            "model": {"providerID": "anthropic", "id": "claude-opus-4-5"}, "tokens": tokens,
            "content": [{"type": "text", "text": "Half of an answer"}]});
        if !error.is_null() {
            row["error"] = error;
        }
        row
    };
    let pi = |id: &str, stop: &str, api: &str, usage: Value| {
        json!({"type": "message", "id": id, "parentId": null, "timestamp": "2026-11-04T10:15:41.765Z",
            "message": {"role": "assistant", "content": [{"type": "text", "text": "Half of an answer"}],
                "api": api, "provider": "anthropic", "model": "claude-opus-4-5",
                "responseId": "resp_1", "usage": usage, "stopReason": stop,
                "timestamp": 1_793_787_339_000u64}})
    };
    let gemini = |id: &str, status: u64| {
        json!({"id": id, "role": "model", "kind": "model", "status": status, "stepDigest": "d",
            "createdAt": 1_793_787_339_000u64, "finishedAt": 1_793_787_340_000u64,
            "parts": [{"text": "Held partial response."}]})
    };
    let claude = |ending, input| StepFacts {
        mid: String::new(),
        provider: "anthropic".into(),
        model: "claude-opus-4-5".into(),
        host_message_id: Some("msg_1".into()),
        input_tokens: input,
        step_timing: timing(3_000, ending),
        reply_marker: true,
        ..Default::default()
    };
    let named = |mid: &str, facts: StepFacts| {
        Some(StepFacts {
            mid: mid.into(),
            ..facts
        })
    };
    let counted =
        json!({"input": 120, "output": 30, "reasoning": 10, "cache": {"read": 4000, "write": 500}});
    let zeros = json!({"input": 0, "output": 0, "reasoning": 0, "cache": {"read": 0, "write": 0}});
    let pi_counts =
        json!({"input": 11, "output": 7, "cacheRead": 900, "cacheWrite": 0, "totalTokens": 918});
    let aborted = json!({"type": "aborted", "message": "Step interrupted"});
    vec![
        Rows {
            harness: host::OPENCODE2,
            finished: opencode("m_whole", Value::Null, counted.clone()),
            finished_facts: None,
            stopped: opencode(REPLY, aborted.clone(), zeros),
            facts: None,
            ids: vec![REPLY],
            events: 2,
        },
        // The provider reported every count before the stop.
        Rows {
            harness: host::OPENCODE2,
            finished: opencode("m_whole", Value::Null, counted.clone()),
            finished_facts: None,
            stopped: opencode(REPLY, aborted, counted),
            facts: None,
            ids: vec![REPLY],
            events: 2,
        },
        Rows {
            harness: host::PI,
            finished: pi(
                "m_whole",
                "toolUse",
                "anthropic-messages",
                pi_counts.clone(),
            ),
            finished_facts: None,
            stopped: pi(REPLY, "aborted", "anthropic-messages", pi_counts.clone()),
            facts: None,
            ids: vec![REPLY],
            events: 2,
        },
        Rows {
            harness: host::PI,
            finished: pi(
                "m_whole",
                "toolUse",
                "openai-completions",
                pi_counts.clone(),
            ),
            finished_facts: None,
            stopped: pi(REPLY, "aborted", "openai-completions", pi_counts),
            facts: None,
            ids: vec![REPLY],
            events: 2,
        },
        // Nothing but the gateway knows what an Antigravity reply cost, and it reports a
        // finished one only.
        Rows {
            harness: host::ANTIGRAVITY,
            finished: gemini("m_whole", 3),
            finished_facts: named(
                "m_whole",
                StepFacts {
                    host_request_id: Some("attempt-1".into()),
                    ..claude(StepEnding::Completed, Some(23))
                },
            ),
            stopped: gemini(REPLY, 6),
            facts: None,
            ids: vec!["m_half@1793787339000"],
            events: 1,
        },
        // Claude Code writes one reply in a row per block.
        Rows {
            harness: host::CLAUDE_CODE,
            finished: json!({"role": "assistant", "content": [{"type": "text", "text": "Whole."}]}),
            finished_facts: named(
                "m_whole",
                StepFacts {
                    host_message_id: Some("msg_0".into()),
                    ..claude(StepEnding::Completed, Some(40))
                },
            ),
            stopped: json!({"role": "assistant", "content": [{"type": "text", "text": "Half of an answer"}]}),
            facts: named(REPLY, claude(StepEnding::Interrupted, None)),
            ids: vec!["row-1", "row-2"],
            events: 2,
        },
    ]
}

/// The provider bills what it produced before the stop, so a dropped reply is counted as a
/// stored one is: the same record, the same event at the same place, and the same totals
/// of the run and the session. Folding the run's totals again finds them, too.
#[tokio::test]
async fn a_dropped_reply_is_counted_as_a_stored_one() {
    for rows in rows() {
        let harness = rows.harness;
        let mut spend = Vec::new();
        for drops in [false, true] {
            // The chat starts on the stand-in's own rows and becomes one of `harness`.
            let rig = Rig::on(if harness == host::OPENCODE2 {
                fixture()
            } else {
                fixture_for_harness_move(host::OPENCODE2, harness)
            })
            .await;
            let mut session = rig.f.runner.session(&rig.key).unwrap().unwrap();
            session.harness = harness.into();
            let store = &rig.f.runner.store;
            store
                .write(&rig.key, |tx| tx.put_session(&session, 1_000_000))
                .unwrap();
            rig.store("m_whole", &rows.finished, rows.finished_facts.clone())
                .await;
            rig.stop();
            let end = rig.end();
            if drops {
                let dropped = rig
                    .drop_reply(REPLY, &rows.stopped, rows.facts.clone(), &rows.ids)
                    .await;
                assert!(dropped, "{harness}");
                assert_eq!(rig.end(), end, "{harness}: it takes no number");
                let listed = rig.f.runner.excluded_host_messages(&rig.key).unwrap();
                assert_eq!(listed, rows.ids.iter().map(|id| (*id).to_owned()).collect());
            } else {
                rig.store(REPLY, &rows.stopped, rows.facts.clone()).await;
                assert_eq!(rig.end(), end + 1);
            }
            let told = rig.spend().await;
            assert_eq!(
                told["events"].as_array().unwrap().len(),
                rows.events,
                "{harness}: {told}"
            );
            // What a host told beside a finished reply's body isn't stored with it, so the
            // totals can be folded again only without.
            if rows.finished_facts.is_none() {
                let line = rig.line();
                store
                    .write(&rig.key, |tx| tx.reproject_runs(&line, [rig.run.as_str()]))
                    .unwrap();
                assert_eq!(rig.spend().await, told, "{harness}: folded again");
            }
            spend.push(told);
        }
        assert_eq!(spend[1], spend[0], "{harness}");
    }
}

/// An undo of the next prompt leaves the stopped step in its run's totals, one that goes
/// further back takes it out, and a move of the history to a new line takes it along.
#[tokio::test]
async fn a_dropped_replys_step_goes_with_the_entries_before_it() {
    let rig = Rig::start().await;
    let rows = &rows()[0];
    rig.store("m_whole", &rows.finished, None).await;
    rig.stop();
    assert!(rig.drop_reply(REPLY, &rows.stopped, None, &rows.ids).await);
    let counted = rig.run_facts().usage;
    let prompt =
        json!({"id": "m_next", "type": "user", "time": {"created": 9_000}, "text": "Next."});
    rig.store("m_next", &prompt, None).await;
    let line = rig.line();
    let store = &rig.f.runner.store;
    // A new line with the entries before the reply, under their numbers.
    let opening = json!({"id": "m_hello", "type": "user", "time": {"created": 1}, "text": "hello"});
    let kept = [
        ("m_hello", "user", &opening),
        ("m_whole", "assistant", &rows.finished),
    ];
    let raw = kept.map(|(_, _, body)| body.to_string());
    let digests = kept.map(|(_, _, body)| store::transcript::digest(body));
    let inputs: Vec<_> = kept
        .iter()
        .enumerate()
        .map(|(at, (mid, role, _))| EntryInput {
            mid,
            raw: &raw[at],
            written_at: 1_000,
            role,
            parent_mid: None,
            origin: "host",
            host_semantic_digest: &digests[at],
            entry_digest: &digests[at],
            run_id: Some(&rig.run),
            delivered_as: None,
            anchor_mid: None,
            tag_rendered: false,
        })
        .collect();
    let profile = crate::compaction::OPENCODE2_SERIALIZER_PROFILE;
    let moved = store
        .write(&rig.key, |tx| {
            tx.create_lineage("elsewhere")?;
            tx.append_entries_as(profile, "elsewhere", &inputs, SourceCheckpoint::default())?;
            tx.move_dropped_steps(&line, "elsewhere")?;
            let moved = tx.run_facts("elsewhere", &rig.run)?;
            // And back again, for the cuts below.
            tx.move_dropped_steps("elsewhere", &line)?;
            tx.reproject_runs(&line, [rig.run.as_str()])?;
            Ok(moved)
        })
        .unwrap()
        .unwrap();
    assert_eq!(moved.usage, counted);
    assert_eq!(rig.run_facts().usage, counted);
    // A line copied whole takes the step along, also when its totals are folded again.
    let copied = store
        .write(&rig.key, |tx| {
            tx.copy_lineage(&line, "copied")?;
            tx.reproject_runs("copied", [rig.run.as_str()])?;
            let copied = tx.run_facts("copied", &rig.run)?;
            tx.move_dropped_steps("copied", &line)?;
            tx.reproject_runs(&line, [rig.run.as_str()])?;
            Ok(copied)
        })
        .unwrap()
        .unwrap();
    assert_eq!(copied.usage, counted);

    let cut = |keep_end: u64| {
        let plan = LineCut {
            lineage: line.clone(),
            end: rig.end(),
            keep_end,
        };
        let cut = store
            .write(&rig.key, |tx| tx.cut_current_line(&plan, 1_000_000))
            .unwrap();
        assert!(matches!(cut, CutOutcome::Cut(_)));
    };
    let end = rig.end();
    cut(end - 1);
    assert_eq!(rig.run_facts().usage, counted);
    cut(end - 2);
    let left = rig.run_facts().usage;
    assert_eq!((left.steps, left.stopped_steps), (0, None), "{left:?}");
}

/// The reply is gone from every read, the list names it, and the next message has the
/// number it would have had.
#[tokio::test]
async fn a_dropped_reply_leaves_no_trace_in_the_session() {
    let rig = Rig::start().await;
    // The list counts also while runs aren't resumed after a restart.
    rig.f.runner.set_resume_after_restart(false);
    let rows = &rows()[0];
    rig.stop();
    let end = rig.end();
    assert!(rig.drop_reply(REPLY, &rows.stopped, None, &rows.ids).await);
    let mut surface = json!({});
    rig.f
        .runner
        .answer_message_exclusions(&rig.key, &mut surface)
        .unwrap();
    assert_eq!(surface["excluded_message_ids"], json!([REPLY]));
    // The harness may take the next prompt before the runner knew: that run's first request
    // asks what to leave out.
    assert_eq!(rig.f.runner.run_start_asks(&rig.key), Some("stopped"));
    // The harness still has it, and hands it over once more with what follows.
    rig.f.host.push(rows.stopped.clone());
    let prompt =
        json!({"id": "m_next", "type": "user", "time": {"created": 9_000}, "text": "Next."});
    rig.f.host.push(prompt);
    rig.f.host.stop_turn(&rig.f.host.only());
    rig.f.observe(&rig.key).await;
    let page = rig
        .f
        .call(&owner(), "session.read", json!({"from_ordinal": 0}))
        .await
        .unwrap();
    let history = rig
        .f
        .call(&owner(), "session.history", json!({"limit": 50}))
        .await
        .unwrap();
    for text in [page.to_string(), history.to_string()] {
        assert!(!text.contains(REPLY) && !text.contains("Half of"), "{text}");
    }
    let next = page["messages"].as_array().unwrap().last().unwrap();
    assert_eq!(
        (&next["mid"], &next["ordinal"]),
        (&json!("m_next"), &json!(end))
    );
}

/// Dropped only when a stop ended it, when no version stored it before, and when none of its
/// calls was handed to a tool. Otherwise nothing changes, and the host stores it.
#[tokio::test]
async fn a_reply_that_no_stop_cut_or_that_is_known_stays() {
    let rows = rows();
    let whole = &rows[0].finished;
    let stopped = &rows[0].stopped;
    type Prepare = fn(&Rig);
    let cases: [(&str, Prepare, bool); 6] = [
        ("nobody stopped the run", |_| (), false),
        (
            "the module ended the run",
            |rig| {
                rig.change_run(|run| {
                    run.cancel_requested = true;
                    run.state = "error".into();
                    run.ended_at = Some(1);
                })
            },
            false,
        ),
        (
            "the run had its answer",
            |rig| {
                rig.change_run(|run| {
                    run.cancel_requested = true;
                    run.state = "completed".into();
                    run.ended_at = Some(1);
                })
            },
            false,
        ),
        (
            "a call was handed out",
            |rig| {
                rig.stop();
                rig.hand_out(REPLY);
            },
            false,
        ),
        (
            "the stop ended the run already",
            |rig| {
                rig.change_run(|run| {
                    run.cancel_requested = true;
                    run.state = "cancelled".into();
                    run.ended_at = Some(1);
                })
            },
            true,
        ),
        (
            "another reply's call was handed out",
            |rig| {
                rig.stop();
                rig.hand_out("m_whole");
            },
            true,
        ),
    ];
    for (name, prepare, dropped) in cases {
        let rig = Rig::start().await;
        prepare(&rig);
        assert_eq!(
            rig.drop_reply(REPLY, stopped, None, &[REPLY]).await,
            dropped,
            "{name}"
        );
        let listed = rig.f.runner.excluded_host_messages(&rig.key).unwrap();
        assert_eq!(listed.contains(REPLY), dropped, "{name}");
        let steps = rig.spend().await["events"].as_array().unwrap().len();
        assert_eq!(steps, usize::from(dropped), "{name}");
    }
    let rig = Rig::start().await;
    rig.stop();
    assert!(
        !rig.drop_reply("m_whole", whole, None, &["m_whole"]).await,
        "it ended by itself"
    );
    rig.store(REPLY, stopped, None).await;
    assert!(
        !rig.drop_reply(REPLY, stopped, None, &[REPLY]).await,
        "it is stored"
    );
    assert!(rig
        .f
        .runner
        .excluded_host_messages(&rig.key)
        .unwrap()
        .is_empty());
    // Of a reply in several rows, one is enough.
    assert!(
        !rig.drop_reply(
            "m_other",
            &json!({"id": "m_other", "type": "assistant",
        "error": {"type": "aborted"}, "time": {"created": 1, "completed": 2}, "content": []}),
            None,
            &["m_other", REPLY]
        )
        .await
    );
}

/// A Claude Code answer whose request nobody watched to its end, because the module restarted
/// after the stop: one without the reason it ended for is unfinished and goes, and one with
/// it stays.
#[tokio::test]
async fn an_answer_stopped_before_a_restart_is_told_by_its_missing_reason() {
    for finish in [None, Some("end_turn")] {
        let rig = Rig::on(fixture_for_harness_move(host::OPENCODE2, host::CLAUDE_CODE)).await;
        let mut session = rig.f.runner.session(&rig.key).unwrap().unwrap();
        session.harness = host::CLAUDE_CODE.into();
        let store = &rig.f.runner.store;
        store
            .write(&rig.key, |tx| tx.put_session(&session, 1_000_000))
            .unwrap();
        rig.stop();
        let body = json!({"role": "assistant", "content": [{"type": "text", "text": "Half"}]});
        let facts = StepFacts {
            mid: REPLY.into(),
            provider: "anthropic".into(),
            model: "claude-opus-4-5".into(),
            input_tokens: Some(7),
            finish_reason: finish.map(str::to_owned),
            ..Default::default()
        };
        let dropped = rig.drop_reply(REPLY, &body, Some(facts), &[REPLY]).await;
        assert_eq!(dropped, finish.is_none(), "{finish:?}");
    }
}

/// A reader gets no more of the reply, and never hears that it finished. It is told to drop the
/// words it had right before the run's end, also when it fetches everything only then.
#[tokio::test]
async fn a_live_reader_drops_the_words_before_it_hears_of_the_end() {
    let rig = Rig::start().await;
    let runner = &rig.f.runner;
    let from_now = json!({"from": "live"});
    let mut live = runner.subscribe(&owner(), &from_now).await.unwrap();
    let mut slow = runner.subscribe(&owner(), &from_now).await.unwrap();
    let words = |text: &str| EventBatch {
        batch: vec![
            json!({"kind": "display", "event": {"type": "text_delta", "mid": REPLY,
            "part": "0", "delta": text}}),
        ],
        gap: false,
    };
    let started = EventBatch {
        batch: vec![json!({"kind": "control", "role": "assistant",
            "event": {"type": "message_started", "mid": REPLY}})],
        gap: false,
    };
    runner.ingest_events(&rig.key, started).await.unwrap();
    runner.ingest_events(&rig.key, words("Half")).await.unwrap();
    rig.stop();
    let mut events = Vec::new();
    let mut read = |live: &mut Subscription| {
        for frame in runner.poll(live).unwrap() {
            if frame["event"]["type"].is_string() {
                events.push(frame["event"].clone());
            }
        }
        events.clone()
    };
    read(&mut live);
    assert!(
        rig.drop_reply(REPLY, &rows()[0].stopped, None, &[REPLY])
            .await
    );
    runner
        .ingest_events(&rig.key, words(" of it"))
        .await
        .unwrap();
    // The host's own word about its turn ends the run.
    *rig.f.host.failed_turn.lock().unwrap() = Some(json!({"type": "aborted"}));
    rig.f.host.stop_turn(&rig.f.host.only());
    rig.f.observe(&rig.key).await;
    let events = read(&mut live);
    let of = |kind: &str| -> Vec<&Value> {
        events
            .iter()
            .filter(|event| event["type"] == kind)
            .collect()
    };
    assert_eq!(of("text_delta").len(), 1, "{events:?}");
    assert!(of("message_finished").is_empty(), "{events:?}");
    let ended = of("run_finished");
    assert_eq!(ended.len(), 1, "{events:?}");
    assert!(ended[0].to_string().contains("cancelled"), "{events:?}");
    let last: Vec<_> = events.iter().rev().take(2).map(|e| &e["type"]).collect();
    assert_eq!(last, ["run_finished", "display_reset"], "{events:?}");
    assert_eq!(of("display_reset").len(), 1, "{events:?}");
    let kinds = |events: &[Value]| -> Vec<String> {
        let kinds = events.iter().filter_map(|event| event["type"].as_str());
        kinds.map(str::to_owned).collect()
    };
    let fetched = runner.poll(&mut slow).unwrap();
    let fetched: Vec<_> = fetched.iter().map(|frame| frame["event"].clone()).collect();
    assert_eq!(kinds(&fetched), kinds(&events));
    // One that attaches now gets none of the words.
    let mut late = runner.subscribe(&owner(), &json!({})).await.unwrap();
    let shown = json!(runner.poll(&mut late).unwrap()).to_string();
    assert!(!shown.contains("Half"), "{shown}");
}

/// A stopped step whose provider had begun its reply is billed, so the run's end keeps the
/// money set aside for it.
#[tokio::test]
async fn a_dropped_reply_keeps_its_runs_spending_hold() {
    for began in [true, false] {
        let rig = Rig::start().await;
        let mut reply = rows()[0].stopped.clone();
        if !began {
            reply["content"] = json!([]);
            reply["time"].as_object_mut().unwrap().remove("firstToken");
        }
        rig.stop();
        assert!(rig.drop_reply(REPLY, &reply, None, &[REPLY]).await);
        let line = rig.line();
        let kept = rig
            .f
            .runner
            .store
            .read(&rig.key, |tx| {
                tx.last_step_stopped_after_reply(&line, &rig.run)
            })
            .unwrap();
        assert_eq!(kept, began);
    }
}
