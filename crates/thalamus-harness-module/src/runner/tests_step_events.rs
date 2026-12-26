//! Step hints (`step.finished.v1`) of OpenCode 2 sessions and Pi heads: one per finished
//! step, carrying the counts and times its host stored, queued after the write that
//! records the step and ahead of its run's `turn_ended`.
use crate::runner::stand_in::{fixture, owner, Fixture};
use crate::runner::store::entries::{EntryInput, SourceCheckpoint};
use crate::runner::tests::send;
use crate::runner::{RunRecord, SessionRecord};
use crate::session_events::{Notice, Publisher, STEP_FINISHED};
use cortexkit_role_llm_runner::step_events::{decode_step_finished, StepFinished};
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::Duration;
use thalamus_harness::contract::HarnessIdentity;

fn publisher(f: &Fixture) -> Arc<Publisher> {
    f.runner.set_step_message_id(false);
    f.runner.set_claude_code_step_key(false);
    let publisher = Publisher::open(f.store.clone(), &crate::session_events::Unreported).unwrap();
    f.runner.set_step_publisher(publisher.clone());
    publisher
}

/// A step hint's body as a reader decodes it from the live subject.
fn decoded(notice: &Notice) -> StepFinished {
    let subject = notice.subject_for("acme", crate::MODULE_ID).unwrap();
    assert_eq!(
        subject, "ck.acme.live.thalamus-harness.step.finished.v1",
        "{notice:?}"
    );
    decode_step_finished(&subject, notice.body.as_bytes()).unwrap()
}

fn steps(queued: &[Notice]) -> Vec<StepFinished> {
    queued
        .iter()
        .filter(|notice| notice.event_name == STEP_FINISHED)
        .map(decoded)
        .collect()
}

/// A finished OpenCode 2 model step as OpenCode 2 stores it: the times its model call
/// started and ended, its model, and the token counts OpenCode wrote.
fn opencode2_step(id: &str, created: u64, completed: u64, finish: &str, tokens: Value) -> Value {
    json!({"id": id, "type": "assistant", "time": {"created": created, "completed": completed},
        "finish": finish, "model": {"providerID": "anthropic", "id": "claude-opus-4-5"},
        "tokens": tokens, "content": [{"type": "text", "text": "step"}]})
}

/// A Pi assistant journal entry: the message stamped when its model call started
/// (`message.timestamp`), the entry when it was written (`timestamp`).
fn pi_step(id: &str, stop: Option<&str>) -> Value {
    let mut entry = json!({"type": "message", "id": id, "parentId": null,
        "timestamp": "2026-11-04T10:15:41.765Z",
        "message": {"role": "assistant", "content": [{"type": "text", "text": "step"}],
            "api": "anthropic-messages", "provider": "anthropic", "model": "claude-opus-4-5",
            "usage": {"input": 11, "output": 7, "cacheRead": 900, "cacheWrite": 0,
                "totalTokens": 918},
            "timestamp": 1_793_787_339_000u64}});
    if let Some(stop) = stop {
        entry["message"]["stopReason"] = json!(stop);
    }
    entry
}

/// The fixture's OpenCode 2 session with one active run: its key and the run's id.
async fn active_run(f: &Fixture) -> (String, String) {
    let key = owner().session_ref().unwrap();
    let sent = f
        .call(&owner(), "session.send", send("hello", "a"))
        .await
        .unwrap();
    f.handover_finished(&key).await;
    f.observe(&key).await;
    let run = sent["run_id"].as_str().expect("a send names its run");
    (key, run.to_owned())
}

/// Make the fixture's session one of `harness`'s, as its host reports it.
fn host_session_as(f: &Fixture, key: &str, harness: &str, identity: HarnessIdentity) {
    let mut record: SessionRecord = f.runner.session(key).unwrap().unwrap();
    record.harness = harness.into();
    record.host.as_mut().unwrap().host.harness = identity;
    f.runner
        .store
        .write(key, |tx| tx.put_session(&record, 1_000_000))
        .unwrap();
}

/// Store `row` under `run` as message `mid` of `harness`'s session `key`, in one write
/// that also logs the run's end when `ending` names its state, and answer the notices
/// that write queued, in queue order.
async fn store_row(
    f: &Fixture,
    publisher: &Publisher,
    key: &str,
    harness: &str,
    (run, mid, row): (&str, &str, &Value),
    ending: Option<&str>,
) -> Vec<Notice> {
    let before = publisher.pending_for_test(0).await.len();
    let lineage = f.runner.session(key).unwrap().unwrap().lineage;
    let raw = row.to_string();
    let digest = crate::runner::store::transcript::digest(row);
    let role = if harness == crate::runner::host::PI {
        row["message"]["role"].as_str()
    } else if harness == crate::runner::host::CLAUDE_CODE {
        row["role"].as_str()
    } else {
        row["type"].as_str()
    }
    .unwrap();
    f.runner
        .store
        .write(key, |tx| {
            tx.append_entries_as(
                crate::compaction::serializer_profile(harness).unwrap(),
                &lineage,
                &[EntryInput {
                    mid,
                    raw: &raw,
                    written_at: 1_000,
                    role,
                    parent_mid: None,
                    origin: "host",
                    host_semantic_digest: &digest,
                    entry_digest: &digest,
                    run_id: Some(run),
                    delivered_as: None,
                    anchor_mid: None,
                    tag_rendered: false,
                }],
                SourceCheckpoint::default(),
            )?;
            if let Some(state) = ending {
                tx.event(json!({"event": "run_ended", "run_id": run, "state": state}));
            }
            Ok(())
        })
        .unwrap();
    publisher.pending_for_test(0).await.split_off(before)
}

/// OpenCode 2 stamps `completed` once the step's tools have run, so the times of the
/// model's own reply end at `streamed`. A time whose stamp is missing or out of order is
/// left out, never sent as zero, and the hint still goes out.
#[tokio::test]
async fn a_hint_times_the_models_reply_without_the_tools_that_ran_after() {
    let f = fixture();
    let publisher = publisher(&f);
    let (key, _) = active_run(&f).await;
    let cases = [
        (
            json!({"firstToken": 2_100, "streamed": 2_350}),
            (Some(350), Some(250)),
        ),
        (
            json!({"firstToken": 2_100, "streamed": 2_100}),
            (Some(100), Some(0)),
        ),
        (json!({"streamed": 2_350}), (Some(350), None)),
        (json!({"firstToken": 2_100}), (None, None)),
        (
            json!({"firstToken": 2_350, "streamed": 2_100}),
            (Some(100), None),
        ),
        (
            json!({"firstToken": 1_900, "streamed": 2_350}),
            (Some(350), None),
        ),
        (
            json!({"firstToken": 1_800, "streamed": 1_900}),
            (None, None),
        ),
    ];
    for (at, (time, _)) in cases.iter().enumerate() {
        let mut row = opencode2_step(
            &format!("m_step_{at}"),
            2_000,
            90_000,
            // Only the last reply ends the turn.
            if at + 1 < cases.len() {
                "tool-calls"
            } else {
                "stop"
            },
            json!({"input": 12, "output": 30}),
        );
        for (name, value) in time.as_object().unwrap() {
            row["time"][name] = value.clone();
        }
        f.host.push(row);
    }
    f.host.stop_turn(&f.host.only());
    f.observe(&key).await;
    let queued = tokio::time::timeout(
        Duration::from_secs(5),
        publisher.pending_for_test(cases.len() + 2),
    )
    .await
    .expect("the turn's notices did not reach the publisher");
    println!("CONTENT_TIMES_BODY {}", queued[1].body);
    let sent: Vec<_> = steps(&queued)
        .iter()
        .map(|hint| (hint.sent_to_last_content_ms, hint.first_to_last_content_ms))
        .collect();
    let wanted: Vec<_> = cases.iter().map(|(_, wanted)| *wanted).collect();
    assert_eq!(sent, wanted);
}

fn cancel_requested(f: &Fixture, key: &str, run: &str) {
    f.runner
        .store
        .write(key, |tx| {
            let mut record: RunRecord = tx.run_state(run)?.unwrap();
            record.cancel_requested = true;
            tx.put_run_state(run, &record)
        })
        .unwrap();
}

/// A turn of two model steps on an OpenCode 2 session publishes one hint per step, each
/// with the counts and times OpenCode stored for it, in step order, after the turn's
/// start and before its end. A count OpenCode stored as zero is sent as zero: the row
/// usage-steps records later from the same host record carries it too, and the hint's
/// row must describe the step as that row does.
#[tokio::test]
async fn each_finished_step_queues_one_hint_with_its_counts_and_times() {
    let f = fixture();
    let publisher = publisher(&f);
    let (key, run) = active_run(&f).await;
    f.host.push(opencode2_step(
        "m_step_1",
        2_000,
        2_400,
        "tool-calls",
        json!({"input": 120, "output": 30, "reasoning": 10, "cache": {"read": 4000, "write": 500}}),
    ));
    f.host.push(opencode2_step(
        "m_step_2",
        2_500,
        3_100,
        "stop",
        json!({"input": 15, "output": 60, "reasoning": 0, "cache": {"read": 4600, "write": 0}}),
    ));
    f.host.stop_turn(&f.host.only());
    f.observe(&key).await;
    let queued = tokio::time::timeout(Duration::from_secs(5), publisher.pending_for_test(4))
        .await
        .expect("the turn's notices did not reach the publisher");
    let names: Vec<&str> = queued.iter().map(|n| n.event_name.as_str()).collect();
    assert_eq!(
        names,
        ["turn_started", STEP_FINISHED, STEP_FINISHED, "turn_ended"],
        "{queued:?}"
    );
    println!("STEP_FINISHED_BODY {}", queued[1].body);
    let hints = steps(&queued);
    let lineage = f.runner.session(&key).unwrap().unwrap().lineage;
    let finish = |raw: &str| {
        cortexkit_role_llm_runner::finish::normalize("ai-sdk", Some(raw), false)
            .unwrap()
            .unwrap()
            .as_str()
            .to_owned()
    };
    for (hint, mid) in hints.iter().zip(["m_step_1", "m_step_2"]) {
        assert_eq!(hint.runner, crate::MODULE_ID);
        assert_eq!(hint.session_ref, key, "the runner's own session reference");
        assert_eq!(
            (hint.harness.as_str(), hint.session.as_str()),
            ("opencode2", "s1")
        );
        assert_eq!(hint.log_incarnation, lineage);
        assert_eq!(hint.run_id, run);
        assert_eq!(hint.step_id, mid);
        assert_eq!(hint.harness_step_ref.as_deref(), Some(mid));
        assert_eq!(hint.attempt.get(), 1);
        assert_eq!(hint.terminal_status, "completed");
        assert_eq!(
            (hint.provider.as_str(), hint.model.as_str()),
            ("anthropic", "claude-opus-4-5")
        );
        assert_eq!(hint.route_decision_id, None);
        assert_eq!(hint.sent_to_last_content_ms, None);
    }
    assert!(hints[0].seq < hints[1].seq, "{hints:?}");
    assert_eq!(
        (hints[0].started_at_ms, hints[0].finished_at_ms),
        (2_000, 2_400)
    );
    assert_eq!(
        (hints[1].started_at_ms, hints[1].finished_at_ms),
        (2_500, 3_100)
    );
    // The first step: uncached input, cache reads and writes as stored; output counts
    // reasoning, which OpenCode stores apart.
    assert_eq!(
        (
            hints[0].input_tokens,
            hints[0].cached_input_tokens,
            hints[0].cache_write_tokens,
            hints[0].output_tokens,
            hints[0].reasoning_tokens,
            hints[0].reasoning_included_in_output
        ),
        (
            Some(120),
            Some(4000),
            Some(500),
            Some(40),
            Some(10),
            Some(true)
        )
    );
    assert_eq!(
        hints[0].finish_reason.as_deref(),
        Some(finish("tool-calls").as_str())
    );
    assert_eq!(
        (
            hints[1].input_tokens,
            hints[1].cached_input_tokens,
            hints[1].cache_write_tokens,
            hints[1].output_tokens,
            hints[1].reasoning_tokens,
            hints[1].reasoning_included_in_output
        ),
        (Some(15), Some(4600), Some(0), Some(60), Some(0), Some(true))
    );
    assert_eq!(
        hints[1].finish_reason.as_deref(),
        Some(finish("stop").as_str())
    );
    let body: Value = serde_json::from_str(&queued[2].body).unwrap();
    assert_eq!(
        (&body["cache_write_tokens"], &body["reasoning_tokens"]),
        (&json!(0), &json!(0)),
        "stored zeros are sent: {body}"
    );
    assert!(body.get("route_decision_id").is_none(), "{body}");
    // The hints are grouped with the session's turn events, which name the session by
    // its host's own id.
    assert!(queued
        .iter()
        .all(|notice| notice.session_ref == queued[0].session_ref));
}

/// A run started under a routing decision names it on each of its steps' hints, so a
/// reader can tie each step's usage to that decision.
#[tokio::test]
async fn a_runs_routing_decision_is_named_on_its_step_hints() {
    let f = fixture();
    let publisher = publisher(&f);
    let key = owner().session_ref().unwrap();
    let mut params = send("hello", "a");
    params["route_decision_id"] = json!("rd_step_hints");
    let sent = f.call(&owner(), "session.send", params).await.unwrap();
    f.observe(&key).await;
    assert!(sent["run_id"].is_string(), "{sent}");
    f.host.push(opencode2_step(
        "m_step_1",
        2_000,
        2_400,
        "stop",
        json!({"input": 12, "output": 3, "reasoning": 0, "cache": {"read": 0, "write": 0}}),
    ));
    f.host.stop_turn(&f.host.only());
    f.observe(&key).await;
    let queued = tokio::time::timeout(Duration::from_secs(5), publisher.pending_for_test(3))
        .await
        .expect("the turn's notices did not reach the publisher");
    let hints = steps(&queued);
    assert_eq!(hints.len(), 1, "{queued:?}");
    assert_eq!(hints[0].route_decision_id.as_deref(), Some("rd_step_hints"));
}

/// A turn that errors before its host stored any answer (here, the runner can't take
/// the session's messages in, and the host stops the turn) has no recorded step, so it
/// ends with no hint.
#[tokio::test]
async fn a_turn_ending_before_its_host_stored_an_answer_queues_no_hint() {
    let f = fixture();
    let publisher = publisher(&f);
    let (key, run) = active_run(&f).await;
    crate::opencode2::driver::hold_up_run(&f.runner, &key);
    f.host.stop_turn(&f.host.only());
    let status = f
        .call(&owner(), "run.status", json!({"run_id": run}))
        .await
        .unwrap();
    assert_eq!(status["state"], "error", "{status}");
    let queued = tokio::time::timeout(Duration::from_secs(5), publisher.pending_for_test(2))
        .await
        .expect("the turn's notices did not reach the publisher");
    let names: Vec<&str> = queued.iter().map(|n| n.event_name.as_str()).collect();
    assert_eq!(names, ["turn_started", "turn_ended"], "{queued:?}");
}

/// A message the host hasn't finished writing is no recorded step and gets no hint; a
/// step the host recorded as failed or stopped gets one, as llm-runner §14.3 asks
/// ("terminal failed, cancelled and interrupted steps are included"): `failed` for an
/// error, `cancelled` when a caller cancelled its run, `interrupted` otherwise.
#[tokio::test]
async fn an_unfinished_step_has_no_hint_and_a_failed_or_stopped_one_says_how_it_ended() {
    let f = fixture();
    let publisher = publisher(&f);
    let (key, run) = active_run(&f).await;
    let status = |queued: Vec<Notice>| {
        steps(&queued)
            .into_iter()
            .map(|hint| hint.terminal_status)
            .collect::<Vec<_>>()
    };
    let opencode2 = crate::runner::host::OPENCODE2;
    let mut unfinished = opencode2_step("o_open", 10, 0, "stop", json!({}));
    unfinished["time"] = json!({"created": 10});
    let mut failed = opencode2_step("o_failed", 10, 20, "error", json!({}));
    failed["error"] = json!({"type": "api_error", "message": "overloaded"});
    let mut stopped = opencode2_step("o_stopped", 10, 20, "other", json!({}));
    stopped["error"] = json!({"type": "aborted", "message": "Step interrupted"});
    let mut cancelled = stopped.clone();
    cancelled["id"] = json!("o_cancelled");
    for (mid, row, expected) in [
        ("o_open", &unfinished, vec![]),
        ("o_failed", &failed, vec!["failed"]),
        ("o_stopped", &stopped, vec!["interrupted"]),
    ] {
        let queued = store_row(&f, &publisher, &key, opencode2, (&run, mid, row), None).await;
        assert_eq!(status(queued), expected, "{mid}");
    }
    cancel_requested(&f, &key, &run);
    let queued = store_row(
        &f,
        &publisher,
        &key,
        opencode2,
        (&run, "o_cancelled", &cancelled),
        None,
    )
    .await;
    assert_eq!(status(queued), ["cancelled"]);

    // Pi writes an assistant entry with no `stopReason` only while its step runs.
    host_session_as(&f, &key, crate::runner::host::PI, HarnessIdentity::Pi);
    let pi = crate::runner::host::PI;
    for (mid, stop, expected) in [
        ("p_open", None, vec![]),
        ("p_failed", Some("error"), vec!["failed"]),
        ("p_cancelled", Some("aborted"), vec!["cancelled"]),
    ] {
        let row = pi_step(mid, stop);
        let queued = store_row(&f, &publisher, &key, pi, (&run, mid, &row), None).await;
        assert_eq!(status(queued), expected, "{mid}");
    }
}

/// A Pi step keeps every count its journal recorded, including a zero. A count absent
/// from the journal stays absent, so the hint agrees with the billing feed's stored row.
#[tokio::test]
async fn a_pi_steps_hint_keeps_each_reported_zero() {
    let f = fixture();
    let publisher = publisher(&f);
    let (key, run) = active_run(&f).await;
    host_session_as(&f, &key, crate::runner::host::PI, HarnessIdentity::Pi);
    let mut row = pi_step("p_counts", Some("stop"));
    row["message"]["usage"]["reasoning"] = json!(0);
    let queued = store_row(
        &f,
        &publisher,
        &key,
        crate::runner::host::PI,
        (&run, "p_counts", &row),
        None,
    )
    .await;
    let hints = steps(&queued);
    assert_eq!(hints.len(), 1, "{queued:?}");
    let hint = &hints[0];
    assert_eq!(
        (
            hint.input_tokens,
            hint.cached_input_tokens,
            hint.cache_write_tokens,
            hint.output_tokens,
            hint.reasoning_tokens,
            hint.reasoning_included_in_output
        ),
        (Some(11), Some(900), Some(0), Some(7), Some(0), Some(true))
    );
    // Pi stamps the reply as its model call starts and the entry as the reply ends.
    assert_eq!(
        (hint.started_at_ms, hint.finished_at_ms),
        (1_793_787_339_000, 1_793_787_341_765)
    );
    assert_eq!(
        (hint.harness.as_str(), hint.provider.as_str()),
        ("pi", "anthropic")
    );
    let notice = queued
        .iter()
        .find(|notice| notice.event_name == STEP_FINISHED)
        .unwrap();
    crate::runner::tests::record_host_parity_sample(
        "pi-step-finished-zero.json",
        &serde_json::from_str(&notice.body).unwrap(),
    );

    let absent_reasoning = pi_step("p_absent_reasoning", Some("stop"));
    let queued = store_row(
        &f,
        &publisher,
        &key,
        crate::runner::host::PI,
        (&run, "p_absent_reasoning", &absent_reasoning),
        None,
    )
    .await;
    let hints = steps(&queued);
    assert_eq!(hints.len(), 1, "{queued:?}");
    assert_eq!(hints[0].cache_write_tokens, Some(0));
    assert_eq!(hints[0].reasoning_tokens, None);
}

/// The key the usage feed records Pi entry `row` under, from `cortexkit_usage_steps`'s
/// own derivation over the entry as Pi stored it, built here apart from the module's
/// reading of it.
fn recorded_pi_key(row: &Value) -> Option<String> {
    let message = &row["message"];
    let usage = &message["usage"];
    let mut entry = cortexkit_usage_steps::PiEntry::new(message["provider"].as_str().unwrap());
    entry.id = row["id"].as_str();
    entry.timestamp = row["timestamp"].as_str();
    entry.is_assistant_message = true;
    entry.response_id = message["responseId"].as_str();
    entry.model = message["model"].as_str();
    entry.input = usage["input"].as_u64();
    entry.output = usage["output"].as_u64();
    entry.cache_read = usage["cacheRead"].as_u64();
    entry.cache_write = usage["cacheWrite"].as_u64();
    entry.reasoning = usage["reasoning"].as_u64();
    cortexkit_usage_steps::pi_step_ref(&entry)
}

/// A Pi journal entry id is unique only within its session file, and the usage feed joins
/// a hint's row to the recorded one on the host and the key alone, so a Pi step's hint
/// names its host record by the recorded row's key (`pi_step_ref`), not the entry id: the
/// provider's response id when Pi stored one, else the entry's id, time, model and counts.
#[tokio::test]
async fn a_pi_steps_hint_names_the_key_its_recorded_row_is_stored_under() {
    let f = fixture();
    let publisher = publisher(&f);
    let (key, run) = active_run(&f).await;
    let pi = crate::runner::host::PI;
    host_session_as(&f, &key, pi, HarnessIdentity::Pi);
    let mut answered = pi_step("p_response", Some("stop"));
    answered["message"]["responseId"] = json!("msg_01XFDUDYJgAACzvnptvVoYEL");
    let plain = pi_step("p_plain", Some("stop"));
    for (mid, row, expected) in [
        (
            "p_response",
            &answered,
            "pi:response:msg_01XFDUDYJgAACzvnptvVoYEL",
        ),
        (
            "p_plain",
            &plain,
            "pi:message:p_plain:1793787341765:anthropic:claude-opus-4-5:Some(11):Some(7):Some(900):Some(0)",
        ),
    ] {
        let queued = store_row(&f, &publisher, &key, pi, (&run, mid, row), None).await;
        let hints = steps(&queued);
        assert_eq!(hints.len(), 1, "{mid}: {queued:?}");
        assert_eq!(hints[0].step_id, mid);
        assert_eq!(hints[0].harness_step_ref.as_deref(), Some(expected), "{mid}");
        assert_eq!(hints[0].harness_step_ref, recorded_pi_key(row), "{mid}");
    }
}

/// A Pi step's key carries the time Pi wrote its entry (`timestamp`), not the time its
/// model call started (`message.timestamp`), as the recorded row's key does.
#[test]
fn a_pi_steps_key_follows_its_entrys_own_time_not_its_messages() {
    let pi = crate::runner::host::PI;
    let row = pi_step("p_time", Some("stop"));
    let key = crate::runner::step_events::harness_step_ref(pi, &row, "p_time").unwrap();
    assert_eq!(Some(&key), recorded_pi_key(&row).as_ref());
    let mut started_earlier = row.clone();
    started_earlier["message"]["timestamp"] = json!(1_793_787_300_000u64);
    assert_eq!(
        crate::runner::step_events::harness_step_ref(pi, &started_earlier, "p_time").unwrap(),
        key
    );
    let mut written_later = row.clone();
    written_later["timestamp"] = json!("2026-11-04T10:15:42.765Z");
    let later = crate::runner::step_events::harness_step_ref(pi, &written_later, "p_time").unwrap();
    assert_ne!(later, key);
    assert_eq!(Some(later), recorded_pi_key(&written_later));
}

/// Log lines a test reads back.
#[derive(Clone, Default)]
struct Logs(Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for Logs {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Logs {
    type Writer = Logs;
    fn make_writer(&'a self) -> Logs {
        self.clone()
    }
}

/// A Pi entry the shared derivation can't key (here, one stored without its `id`) gets no
/// hint, and a warning names the missing member, rather than a hint keyed some other way
/// that would never join its recorded row.
#[tokio::test]
async fn a_pi_step_whose_key_cant_be_derived_gets_no_hint() {
    let f = fixture();
    let publisher = publisher(&f);
    let (key, run) = active_run(&f).await;
    let pi = crate::runner::host::PI;
    host_session_as(&f, &key, pi, HarnessIdentity::Pi);
    let mut row = pi_step("p_no_id", Some("stop"));
    row.as_object_mut().unwrap().remove("id");
    assert_eq!(
        crate::runner::step_events::harness_step_ref(pi, &row, "p_no_id"),
        Err("id")
    );
    let logs = Logs::default();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(logs.clone())
        .with_ansi(false)
        .finish();
    let queued = {
        thalamus_harness_runner::tests::no_log_line_is_lost();
        let _logging = tracing::subscriber::set_default(subscriber);
        store_row(&f, &publisher, &key, pi, (&run, "p_no_id", &row), None).await
    };
    assert!(steps(&queued).is_empty(), "{queued:?}");
    let logged = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
    assert!(
        logged
            .lines()
            .any(|line| line.contains("reason=\"step_hint_ref_unknown\"")
                && line.contains("missing=\"id\"")),
        "{logged}"
    );
}

/// When one write records a run's last step and ends the run, the step's hint goes out
/// just before the run's `turn_ended`, so a reader that takes a turn's end as "no more
/// steps" never misses one.
#[tokio::test]
async fn a_step_recorded_with_its_runs_end_goes_out_before_that_end() {
    let f = fixture();
    let publisher = publisher(&f);
    let (key, run) = active_run(&f).await;
    let row = opencode2_step(
        "m_last",
        2_000,
        2_400,
        "stop",
        json!({"input": 5, "output": 6, "cache": {"read": 7, "write": 8}}),
    );
    let queued = store_row(
        &f,
        &publisher,
        &key,
        crate::runner::host::OPENCODE2,
        (&run, "m_last", &row),
        Some("completed"),
    )
    .await;
    let names: Vec<&str> = queued.iter().map(|n| n.event_name.as_str()).collect();
    assert_eq!(names, [STEP_FINISHED, "turn_ended"], "{queued:?}");
    assert_eq!(steps(&queued)[0].run_id, run);
}

/// A runner's `role.describe` declares `step_events` exactly when its sessions publish
/// step hints: a declaring runner builds a hint for every recorded step, and a runner
/// that builds one declares the group, with the policy the hints follow.
#[tokio::test]
async fn a_runner_publishes_step_hints_exactly_when_its_describe_declares_them() {
    let f = fixture();
    let publisher = publisher(&f);
    let (key, run) = active_run(&f).await;
    let claude = json!({"role": "assistant", "content": [{"type": "text", "text": "step"}]});
    let opencode2 = opencode2_step("d_opencode2", 10, 20, "stop", json!({"output": 3}));
    let pi = pi_step("d_pi", Some("stop"));
    for (harness, identity, describe, mid, row) in [
        (
            crate::runner::host::OPENCODE2,
            HarnessIdentity::Opencode2,
            crate::runner::describe_opencode2(),
            "d_opencode2",
            &opencode2,
        ),
        (
            crate::runner::host::PI,
            HarnessIdentity::Pi,
            crate::runner::describe_pi(),
            "d_pi",
            &pi,
        ),
        (
            crate::runner::host::CLAUDE_CODE,
            HarnessIdentity::ClaudeCode,
            crate::runner::describe_claude_code(),
            "d_claude",
            &claude,
        ),
    ] {
        host_session_as(&f, &key, harness, identity);
        let session = f.runner.session(&key).unwrap().unwrap();
        let mut facts = crate::runner::store::entry_codec::for_harness(harness)
            .unwrap()
            .decode(row)
            .run_facts;
        if harness == crate::runner::host::CLAUDE_CODE {
            crate::runner::window_ingest::fill_step_facts(
                &mut facts,
                &crate::bridge::shim_v4::StepFacts {
                    mid: mid.into(),
                    host_message_id: Some(mid.into()),
                    provider: "anthropic".into(),
                    model: "claude-haiku-5-5".into(),
                    step_timing: Some(crate::bridge::shim_v4::StepTiming {
                        started_at_ms: 10,
                        finished_at_ms: 20,
                        ending: crate::bridge::shim_v4::StepEnding::Completed,
                    }),
                    ..Default::default()
                },
            );
        }
        let notice = crate::runner::step_events::notice(
            &session,
            None,
            &crate::runner::step_events::RecordedStep {
                lineage: &session.lineage,
                ordinal: 1,
                mid,
                run_id: &run,
                row,
                facts: &facts,
            },
            None,
        );
        let declares = describe["capabilities"]
            .as_array()
            .unwrap()
            .iter()
            .any(|group| group == "step_events");
        let count = if harness == crate::runner::host::CLAUDE_CODE {
            usize::from(notice.is_some())
        } else {
            steps(&store_row(&f, &publisher, &key, harness, (&run, mid, row), None).await).len()
        };
        assert_eq!(
            count,
            usize::from(declares),
            "{harness}: declares step_events: {declares}"
        );
        if declares {
            assert_eq!(
                describe["step_events"],
                json!({"granularity": "per_completed_step", "history_key": "harness"}),
                "{harness}"
            );
        }
        assert!(declares, "{harness} declares step_events");
    }
}

#[tokio::test]
async fn claude_code_hints_keep_reported_zeros_and_observed_endings_without_cache() {
    use crate::bridge::shim_v4::{RowKind, StepEnding, StepFacts, StepTiming};
    let f = fixture();
    let (key, run) = active_run(&f).await;
    host_session_as(
        &f,
        &key,
        crate::runner::host::CLAUDE_CODE,
        HarnessIdentity::ClaudeCode,
    );
    let session = f.runner.session(&key).unwrap().unwrap();
    let row = json!({"role": "assistant", "content": [{"type": "text", "text": "answer"}]});
    for (ending, status) in [
        (StepEnding::Completed, "completed"),
        (StepEnding::Failed, "failed"),
        (StepEnding::Interrupted, "interrupted"),
    ] {
        let mut facts =
            crate::runner::store::entry_codec::for_harness(crate::runner::host::CLAUDE_CODE)
                .unwrap()
                .decode(&row)
                .run_facts;
        crate::runner::window_ingest::fill_step_facts(
            &mut facts,
            &StepFacts {
                mid: "msg_cc".into(),
                host_message_id: Some("msg_cc".into()),
                provider: "anthropic".into(),
                model: "claude-haiku-5-5".into(),
                row_kind: Some(if ending == StepEnding::Failed {
                    RowKind::ApiError
                } else {
                    RowKind::Normal
                }),
                input_tokens: Some(0),
                cached_input_tokens: Some(0),
                cache_write_tokens: Some(0),
                output_tokens: Some(7),
                reasoning_tokens: None,
                step_timing: Some(StepTiming {
                    started_at_ms: 10,
                    finished_at_ms: 20,
                    ending,
                }),
                ..Default::default()
            },
        );
        let notice = crate::runner::step_events::notice(
            &session,
            None,
            &crate::runner::step_events::RecordedStep {
                lineage: &session.lineage,
                ordinal: 1,
                mid: "msg_cc",
                run_id: &run,
                row: &row,
                facts: &facts,
            },
            None,
        )
        .unwrap();
        let hint = decoded(&notice);
        assert_eq!(hint.terminal_status, status);
        assert_eq!((hint.started_at_ms, hint.finished_at_ms), (10, 20));
        assert_eq!(
            (
                hint.input_tokens,
                hint.cached_input_tokens,
                hint.cache_write_tokens,
                hint.output_tokens
            ),
            (Some(0), Some(0), Some(0), Some(7))
        );
        assert_eq!(hint.reasoning_tokens, None);
        assert_eq!(hint.reasoning_included_in_output, None);
        assert!(hint.cache.is_none());
        let cancelled = crate::runner::step_events::host_step(
            crate::runner::host::CLAUDE_CODE,
            &row,
            &facts,
            true,
        )
        .unwrap();
        assert_eq!(
            cancelled.terminal_status,
            if ending == StepEnding::Interrupted {
                "cancelled"
            } else {
                status
            }
        );
    }
}

/// A payer store on the fixture, declaring no host to Astrocyte.
struct HeldPayer {
    _dir: tempfile::TempDir,
    payer: std::sync::Arc<crate::payer::Payer>,
}

fn attach_payer(f: &Fixture) -> HeldPayer {
    let dir = tempfile::tempdir().unwrap();
    let (db, high_water) =
        crate::payer::store::open(&crate::payer::store::path(dir.path())).unwrap();
    let payer = std::sync::Arc::new(crate::payer::Payer::with(
        db,
        high_water,
        None,
        Box::new(|| 1_000),
        Default::default(),
    ));
    *f.runner.store.payer.write().unwrap() = Some(payer.clone());
    HeldPayer { _dir: dir, payer }
}

fn billing(id: &str, usage: Value, cache: Option<Value>) -> Value {
    let mut report = crate::payer::report::stand_in(id, "primary", "completed");
    report["usage"] = usage;
    if let Some(cache) = cache {
        report["cache"] = cache;
    }
    report
}

fn cache_of(ttl_ms: u64) -> cortexkit_role_llm_runner::cache::Report {
    cortexkit_role_llm_runner::cache::Report::explicit(ttl_ms).with_warming(
        cortexkit_role_llm_runner::cache::Warming::stopped("cost-cap"),
    )
}

fn cache_json(ttl_ms: u64) -> Value {
    json!({"ttl_ms": ttl_ms, "warming": {"on": false, "stop_reason": "cost-cap"}})
}

/// Payer rows written so far, oldest first.
fn payer_rows(f: &Fixture, payer: &crate::payer::Payer) -> Vec<Value> {
    f.runner.store.payer_drain(payer).unwrap();
    payer
        .store()
        .with_read(|conn| {
            let mut statement = conn.prepare(
                "SELECT attempt_id, harness, session, request_kind, step_ref, usage_json, outcome
                 FROM payer_record ORDER BY seq",
            )?;
            let rows = statement
                .query_map([], |row| {
                    Ok(json!({
                        "attempt_id": row.get::<_, String>(0)?,
                        "harness": row.get::<_, String>(1)?,
                        "session": row.get::<_, String>(2)?,
                        "request_kind": row.get::<_, String>(3)?,
                        "step_ref": row.get::<_, Option<String>>(4)?,
                        "usage_json": row.get::<_, Option<String>>(5)?,
                        "outcome": row.get::<_, Option<String>>(6)?,
                    }))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            Ok(rows)
        })
        .unwrap()
}

fn native_of(f: &Fixture, key: &str) -> String {
    f.runner
        .session(key)
        .unwrap()
        .unwrap()
        .host
        .unwrap()
        .native_id
        .0
}

#[tokio::test(start_paused = true)]
async fn payer_recovers_and_exports_the_attempt_billed_while_it_was_closed() {
    let f = fixture();
    let publisher = publisher(&f);
    let root = tempfile::tempdir().unwrap();
    let blocked = root.path().join("payer");
    std::fs::write(&blocked, "cannot open this as a directory").unwrap();
    f.runner.start_payer(root.path(), None, Default::default());
    assert!(f.runner.payer().is_none());

    let (key, run) = active_run(&f).await;
    let report = billing("during-outage", json!({"input":12,"output":3}), None);
    let acknowledgement = f
        .runner
        .try_route_account_reply(&key, &json!({"op":"report","report":report}))
        .await
        .unwrap();
    assert_eq!(acknowledgement, json!({"choice":null}));
    let row = opencode2_step(
        "m_paid",
        2_000,
        2_400,
        "stop",
        json!({"input":12,"output":3,"reasoning":0,"cache":{"read":0,"write":0}}),
    );
    store_row(
        &f,
        &publisher,
        &key,
        crate::runner::host::OPENCODE2,
        (&run, "m_paid", &row),
        None,
    )
    .await;
    assert!(f.runner.payer().is_none());
    std::fs::remove_file(blocked).unwrap();
    let payer = tokio::time::timeout(std::time::Duration::from_secs(16), async {
        loop {
            if let Some(payer) = f.runner.payer() {
                break payer;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("payer did not open on its first retry");
    for _ in 0..2 {
        let rows = payer_rows(&f, &payer);
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert_eq!(rows[0]["attempt_id"], "during-outage");
        assert_eq!(rows[0]["session"], native_of(&f, &key));
        assert_eq!(rows[0]["step_ref"], "m_paid");
    }
    let credential: String = payer
        .store()
        .with_read(|conn| {
            conn.query_row(
                "SELECT auth_selection FROM payer_record WHERE attempt_id='during-outage'",
                [],
                |row| row.get(0),
            )
        })
        .unwrap();
    assert_eq!(credential, "cred-1");
}

/// Nobody but the module knows what its own gateway's request cost, so a report that the
/// store couldn't take is stored later.
#[tokio::test(start_paused = true)]
async fn a_gateways_billing_report_is_stored_once_the_database_takes_it_again() {
    let f = fixture();
    let (key, _run) = active_run(&f).await;
    let database = |sql: &str| f.store.with_conn(|conn| conn.execute_batch(sql)).unwrap();
    let waiting = || -> u64 {
        f.store
            .with_read(|conn| {
                conn.query_row(
                    "SELECT COUNT(*) FROM harness_runner_payer_report",
                    [],
                    |row| row.get::<_, u32>(0),
                )
            })
            .unwrap()
            .into()
    };
    database(
        "CREATE TRIGGER full_disk BEFORE INSERT ON harness_runner_payer_report
         BEGIN SELECT RAISE(ABORT, 'database or disk is full'); END;",
    );
    let report = billing("no-room", json!({"input": 12, "output": 3}), None);
    f.runner.take_gateway_report(&key, report, None);
    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
    assert_eq!(waiting(), 0);
    database("DROP TRIGGER full_disk");
    tokio::time::sleep(std::time::Duration::from_secs(10)).await;
    assert_eq!(waiting(), 1);
}

/// A report with valid `cache`, matched to the step's row before the hint is built: the
/// hint carries exactly that cache. Declare lists no host, so the facts are not held back
/// for a declaration.
#[tokio::test]
async fn a_matched_billing_report_puts_its_cache_facts_on_the_step_event() {
    let f = fixture();
    let publisher = publisher(&f);
    let held = attach_payer(&f);
    let (key, run) = active_run(&f).await;
    let report = billing(
        "step-cache",
        json!({"input": 12, "output": 3}),
        Some(cache_json(300_000)),
    );
    assert!(f.runner.take_billing_report(&key, &report));
    let row = opencode2_step(
        "m_cache",
        2_000,
        2_400,
        "stop",
        json!({"input": 12, "output": 3, "reasoning": 0, "cache": {"read": 0, "write": 0}}),
    );
    let queued = store_row(
        &f,
        &publisher,
        &key,
        crate::runner::host::OPENCODE2,
        (&run, "m_cache", &row),
        None,
    )
    .await;
    let hints = steps(&queued);
    assert_eq!(hints.len(), 1, "{queued:?}");
    assert_eq!(hints[0].cache.as_ref(), Some(&cache_of(300_000)));
    assert_eq!(
        payer_rows(&f, &held.payer),
        vec![json!({
            "attempt_id": "step-cache",
            "harness": "opencode",
            "session": native_of(&f, &key),
            "request_kind": "main",
            "step_ref": "m_cache",
            "usage_json": null,
            "outcome": "completed",
        })]
    );
    assert_eq!(
        held.payer.health_detail()["steps_without_cache"],
        json!({"no_report_yet": 0, "report_without_cache": 0})
    );
}

#[tokio::test]
async fn step_events_emit_cache_chain_only_when_enabled() {
    let raw_chain = r#"{"continued":false,"reason":"a_later_reason"}"#;
    for (enabled, with_lifetime) in [(false, true), (true, true), (false, false), (true, false)] {
        let f = fixture();
        let publisher = publisher(&f);
        let _held = attach_payer(&f);
        let (key, run) = active_run(&f).await;
        f.runner.set_step_cache_chain(enabled);
        let chain: Value = serde_json::from_str(raw_chain).unwrap();
        let mut cache = if with_lifetime {
            cache_json(300_000)
        } else {
            json!({})
        };
        cache["chain"] = chain;
        let usage = json!({"input": 12, "output": 3});
        assert!(f
            .runner
            .take_billing_report(&key, &billing("chain", usage.clone(), Some(cache))));
        let row = opencode2_step("m_chain", 2_000, 2_400, "stop", usage);
        let queued = store_row(
            &f,
            &publisher,
            &key,
            crate::runner::host::OPENCODE2,
            (&run, "m_chain", &row),
            None,
        )
        .await;
        let mut hints = queued
            .iter()
            .filter(|notice| notice.event_name == STEP_FINISHED);
        let hint = hints.next().expect("the matched row queues a step hint");
        assert!(hints.next().is_none(), "{queued:?}");
        let cache = decoded(hint).cache;
        assert_eq!(cache.is_some(), enabled || with_lifetime);
        assert_eq!(
            cache.as_ref().and_then(|cache| cache.ttl_ms),
            with_lifetime.then_some(300_000)
        );
        assert_eq!(hint.body.contains("\"chain\":"), enabled, "{}", hint.body);
        if enabled {
            assert!(
                hint.body.contains(&format!(r#""chain":{raw_chain}"#)),
                "{}",
                hint.body
            );
        }
    }
}

#[tokio::test]
async fn a_pi_step_takes_the_cache_of_its_matching_response() {
    let f = fixture();
    let publisher = publisher(&f);
    let held = attach_payer(&f);
    let (key, run) = active_run(&f).await;
    let pi = crate::runner::host::PI;
    host_session_as(&f, &key, pi, HarnessIdentity::Pi);
    let cache = json!({"implicit": true, "warming": {"on": true}});
    let mut report = billing(
        "pi-cache",
        json!({"input": 11, "output": 7, "cache_read": 900}),
        Some(cache.clone()),
    );
    report["provider_response_id"] = json!("response-cache");
    assert!(f.runner.take_billing_report(&key, &report));
    let mut row = pi_step("p_cache", Some("stop"));
    row["message"]["responseId"] = json!("response-cache");
    let queued = store_row(&f, &publisher, &key, pi, (&run, "p_cache", &row), None).await;
    let hints = steps(&queued);
    assert_eq!(hints.len(), 1, "{queued:?}");
    assert_eq!(serde_json::to_value(&hints[0].cache).unwrap(), cache);
    let rows = payer_rows(&f, &held.payer);
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0]["step_ref"],
        hints[0].harness_step_ref.as_deref().unwrap()
    );
    assert_eq!(
        held.payer.health_detail()["steps_without_cache"],
        json!({"no_report_yet": 0, "report_without_cache": 0})
    );
}

#[tokio::test]
async fn a_malformed_cache_chain_warns_and_preserves_the_other_step_cache_facts() {
    let f = fixture();
    let publisher = publisher(&f);
    let _held = attach_payer(&f);
    let (key, run) = active_run(&f).await;
    f.runner.set_step_cache_chain(true);
    for (index, (chain, field)) in [
        (json!([false, "expired"]), "cache.chain"),
        (json!({"continued": "false"}), "cache.chain"),
        (json!({"continued": false, "extra": true}), "cache.chain"),
        (
            json!({"continued": true, "reason": "expired"}),
            "cache.chain.reason",
        ),
        (
            json!({"continued": false, "reason": "Expired"}),
            "cache.chain.reason",
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let mut cache = cache_json(300_000);
        cache["chain"] = chain;
        let id = format!("bad-chain-{index}");
        let usage = json!({"input": 12, "output": 3});
        let report = billing(&id, usage.clone(), Some(cache));
        let logs = Logs::default();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(logs.clone())
            .with_ansi(false)
            .finish();
        {
            thalamus_harness_runner::tests::no_log_line_is_lost();
            let _logging = tracing::subscriber::set_default(subscriber);
            assert!(f.runner.take_billing_report(&key, &report));
        }
        let logged = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
        assert_eq!(left_out(&logged), 1, "{report}: {logged}");
        assert!(
            logged.contains("reason=\"cache_facts_unusable\"")
                && logged.contains(&format!("attempt_id=\"{id}\""))
                && logged.contains(&format!("field=\"{field}\"")),
            "{report}: {logged}"
        );
        let row = opencode2_step(&id, 2_000, 2_400, "stop", usage);
        let queued = store_row(
            &f,
            &publisher,
            &key,
            crate::runner::host::OPENCODE2,
            (&run, &id, &row),
            None,
        )
        .await;
        let hints = steps(&queued);
        assert_eq!(hints.len(), 1, "{queued:?}");
        assert_eq!(hints[0].cache, Some(cache_of(300_000)));
    }
}

#[tokio::test]
async fn a_matched_report_without_cache_counts_the_missing_facts() {
    let f = fixture();
    let publisher = publisher(&f);
    let held = attach_payer(&f);
    let (key, run) = active_run(&f).await;
    assert!(f.runner.take_billing_report(
        &key,
        &billing("no-cache", json!({"input": 12, "output": 3}), None)
    ));
    let row = opencode2_step(
        "m_no_cache",
        2_000,
        2_400,
        "stop",
        json!({"input": 12, "output": 3, "reasoning": 0, "cache": {"read": 0, "write": 0}}),
    );
    let queued = store_row(
        &f,
        &publisher,
        &key,
        crate::runner::host::OPENCODE2,
        (&run, "m_no_cache", &row),
        None,
    )
    .await;
    let hints = steps(&queued);
    assert_eq!(hints.len(), 1, "{queued:?}");
    assert_eq!(hints[0].cache, None);
    assert_eq!(
        held.payer.health_detail()["steps_without_cache"],
        json!({"no_report_yet": 0, "report_without_cache": 1})
    );
}

#[tokio::test]
async fn a_rolled_back_step_does_not_count_as_an_event_without_cache() {
    let f = fixture();
    let publisher = publisher(&f);
    let held = attach_payer(&f);
    let (key, run) = active_run(&f).await;
    let row = opencode2_step("m_rolled_back", 2_000, 2_400, "stop", json!({"input": 12}));
    let raw = row.to_string();
    let digest = crate::runner::store::transcript::digest(&row);
    let lineage = f.runner.session(&key).unwrap().unwrap().lineage;
    let before = publisher.pending_for_test(0).await.len();
    let result: Result<(), _> = f.runner.store.write(&key, |tx| {
        tx.append_entries_as(
            crate::compaction::serializer_profile(crate::runner::host::OPENCODE2).unwrap(),
            &lineage,
            &[EntryInput {
                mid: "m_rolled_back",
                raw: &raw,
                written_at: 1_000,
                role: "assistant",
                parent_mid: None,
                origin: "host",
                host_semantic_digest: &digest,
                entry_digest: &digest,
                run_id: Some(&run),
                delivered_as: None,
                anchor_mid: None,
                tag_rendered: false,
            }],
            SourceCheckpoint::default(),
        )?;
        Err(rusqlite::Error::InvalidQuery)
    });
    assert!(result.is_err());
    assert_eq!(publisher.pending_for_test(0).await.len(), before);
    assert_eq!(
        held.payer.health_detail()["steps_without_cache"],
        json!({"no_report_yet": 0, "report_without_cache": 0})
    );
}

/// How often the log says that a report's cache facts were left out. It doesn't count other
/// warnings: a busy computer adds some of its own, about a slow store for example.
fn left_out(logged: &str) -> usize {
    logged.matches("reason=\"cache_facts_unusable\"").count()
}

/// An unusable `cache` drops only those facts. The payer row and its usage are the row of
/// the same report without `cache`, and the step event carries no cache.
#[tokio::test]
async fn an_unusable_cache_keeps_the_payer_row_and_leaves_the_event_without_cache_facts() {
    for (cache, field) in [
        (
            json!({"ttl_ms": 300_000, "implicit": true}),
            "cache.implicit",
        ),
        (json!({"implicit": false}), "cache.implicit"),
        (
            json!({"warming": {"on": true, "stop_reason": "cost-cap"}}),
            "cache.warming.stop_reason",
        ),
        (json!({"ttl_ms": "bad"}), "cache"),
        (json!({"warming": {"on": "bad"}}), "cache"),
        (json!({"ttl_ms": 1, "extra": true}), "cache"),
        (Value::Null, "cache"),
    ] {
        let f = fixture();
        let publisher = publisher(&f);
        let held = attach_payer(&f);
        let (key, run) = active_run(&f).await;
        let report = billing(
            "step-bad",
            json!({"input": 12, "output": 3}),
            Some(cache.clone()),
        );
        let logs = Logs::default();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(logs.clone())
            .with_ansi(false)
            .finish();
        {
            thalamus_harness_runner::tests::no_log_line_is_lost();
            let _logging = tracing::subscriber::set_default(subscriber);
            assert!(f.runner.take_billing_report(&key, &report));
        }
        let logged = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
        assert_eq!(left_out(&logged), 1, "{cache}: {logged}");
        assert!(
            logged.contains("reason=\"cache_facts_unusable\"")
                && logged.contains("attempt_id=\"step-bad\"")
                && logged.contains(&format!("field=\"{field}\"")),
            "{cache}: {logged}"
        );
        if field == "cache" {
            assert!(logged.contains("error="), "{cache}: {logged}");
        }
        let row = opencode2_step(
            "m_bad",
            2_000,
            2_400,
            "stop",
            json!({"input": 12, "output": 3, "reasoning": 0, "cache": {"read": 0, "write": 0}}),
        );
        let queued = store_row(
            &f,
            &publisher,
            &key,
            crate::runner::host::OPENCODE2,
            (&run, "m_bad", &row),
            None,
        )
        .await;
        let hints = steps(&queued);
        assert_eq!(hints.len(), 1, "{cache}: {queued:?}");
        assert_eq!(hints[0].cache, None);
        assert_eq!(hints[0].input_tokens, Some(12));
        assert_eq!(hints[0].output_tokens, Some(3));
        assert_eq!(
            payer_rows(&f, &held.payer),
            vec![json!({
                "attempt_id": "step-bad",
                "harness": "opencode",
                "session": native_of(&f, &key),
                "request_kind": "main",
                "step_ref": "m_bad",
                "usage_json": null,
                "outcome": "completed",
            })],
            "{cache}"
        );
        assert_eq!(
            held.payer.health_detail()["steps_without_cache"],
            json!({"no_report_yet": 0, "report_without_cache": 1})
        );
    }
}

/// A report that arrives after its row does not change the hint already built. The hint
/// has no cache, and the late match still records the payer row.
#[tokio::test]
async fn a_report_arriving_after_the_row_leaves_the_event_without_cache_facts() {
    let f = fixture();
    let publisher = publisher(&f);
    let held = attach_payer(&f);
    let (key, run) = active_run(&f).await;
    let pi = crate::runner::host::PI;
    host_session_as(&f, &key, pi, HarnessIdentity::Pi);
    let mut row = pi_step("p_late", Some("stop"));
    row["message"]["responseId"] = json!("msg_late");
    let queued = store_row(&f, &publisher, &key, pi, (&run, "p_late", &row), None).await;
    let hints = steps(&queued);
    assert_eq!(hints.len(), 1, "{queued:?}");
    assert_eq!(hints[0].cache, None);
    assert_eq!(
        held.payer.health_detail()["steps_without_cache"],
        json!({"no_report_yet": 1, "report_without_cache": 0})
    );
    let pending = publisher.pending_for_test(0).await.len();
    let mut report = billing(
        "late",
        json!({"input": 11, "output": 7}),
        Some(cache_json(60_000)),
    );
    report["provider_response_id"] = json!("msg_late");
    assert!(f.runner.take_billing_report(&key, &report));
    assert_eq!(
        publisher.pending_for_test(0).await.len(),
        pending,
        "a late report does not republish the step event"
    );
    let step_ref = crate::runner::step_events::harness_step_ref(pi, &row, "p_late").unwrap();
    assert_eq!(
        payer_rows(&f, &held.payer),
        vec![json!({
            "attempt_id": "late",
            "harness": "pi",
            "session": native_of(&f, &key),
            "request_kind": "main",
            "step_ref": step_ref,
            "usage_json": null,
            "outcome": "completed",
        })]
    );
    assert_eq!(
        held.payer.health_detail()["steps_without_cache"],
        json!({"no_report_yet": 1, "report_without_cache": 0}),
        "the late match does not count the event again"
    );
}

/// Fixed identities keep compatibility assertions independent of generated run ids.
async fn fixed_step(
    harness: &str,
) -> (
    Fixture,
    SessionRecord,
    Value,
    crate::runner::step_events::EntryFacts,
) {
    let f = fixture();
    let (key, _) = active_run(&f).await;
    let mut session = f.runner.session(&key).unwrap().unwrap();
    session.harness = harness.into();
    session.session = "s1".into();
    session.lineage = "lineage".into();
    let row = match harness {
        "opencode2" => opencode2_step("reply", 10, 20, "stop", json!({"input": 11, "output": 7})),
        "pi" => pi_step("reply", Some("stop")),
        "claude-code" => {
            json!({"role": "assistant", "content": [{"type": "text", "text": "step"}]})
        }
        _ => unreachable!(),
    };
    let mut facts = crate::runner::store::entry_codec::for_harness(harness)
        .unwrap()
        .decode(&row)
        .run_facts;
    if harness == crate::runner::host::CLAUDE_CODE {
        crate::runner::window_ingest::fill_step_facts(
            &mut facts,
            &crate::bridge::shim_v4::StepFacts {
                mid: "reply".into(),
                provider: "anthropic".into(),
                model: "claude-opus-4-5".into(),
                input_tokens: Some(11),
                output_tokens: Some(7),
                step_timing: Some(crate::bridge::shim_v4::StepTiming {
                    started_at_ms: 10,
                    finished_at_ms: 20,
                    ending: crate::bridge::shim_v4::StepEnding::Completed,
                }),
                ..Default::default()
            },
        );
    }
    (f, session, row, facts)
}

fn fixed_notice(
    session: &SessionRecord,
    row: &Value,
    facts: &crate::runner::step_events::EntryFacts,
    mid: &str,
    message_id: bool,
) -> Notice {
    crate::runner::step_events::notice_with_switches(
        session,
        None,
        &crate::runner::step_events::RecordedStep {
            lineage: &session.lineage,
            ordinal: 1,
            mid,
            run_id: "run-1",
            row,
            facts,
        },
        None,
        message_id,
        false,
        crate::runner::step_events::causes::Facts::default(),
    )
    .unwrap()
}

/// The host may render more requests without another module call. Their hints keep
/// the last asked request's view, even if the provider has since accepted another view.
#[tokio::test]
async fn cause_unasked_opencode2_steps_keep_the_last_asked_view_and_floor() {
    let f = fixture();
    let publisher = publisher(&f);
    let (key, run) = active_run(&f).await;
    let session = f.runner.session(&key).unwrap().unwrap();
    f.runner.remember_step_causes(
        &key,
        &session,
        Some(("system", &json!([]))),
        Some(7),
        Some("signed-older".into()),
    );
    let mut asked_ordinal = None;
    for mid in ["asked", "unasked"] {
        let row = opencode2_step(mid, 10, 20, "tool-calls", json!({"input": 11, "output": 7}));
        let queued = store_row(&f, &publisher, &key, "opencode2", (&run, mid, &row), None).await;
        let hints = steps(&queued);
        assert_eq!(hints.len(), 1);
        asked_ordinal.get_or_insert(hints[0].seq);
        assert_eq!(hints[0].view_version, Some(7));
        assert_eq!(hints[0].signed_floor.as_deref(), Some("signed-older"));
        assert_eq!(hints[0].account_ref, None, "routing did not admit this run");
    }
    f.runner.remember_step_causes(
        &key,
        &session,
        Some(("new system", &json!([]))),
        Some(8),
        Some("signed-newer".into()),
    );
    // A late hint for the earlier request must not take the newest request's facts.
    let earlier = f
        .runner
        .store
        .step_causes
        .of(&key, &run, &session.lineage, asked_ordinal.unwrap())
        .unwrap();
    assert_eq!(earlier.view_version, Some(7));
    assert_eq!(earlier.signed_floor.as_deref(), Some("signed-older"));
}

#[tokio::test]
async fn cause_noncompacting_requests_capture_zero_view_and_the_existing_floor() {
    let f = fixture();
    let publisher = publisher(&f);
    let (key, run) = active_run(&f).await;
    f.runner
        .store
        .write(&key, |tx| {
            tx.put_signed_floor(&crate::runner::signed_floor::Floor {
                through_mid: "floor-entry".into(),
                through_ordinal: 0,
                tools_digest: "stored-tools".into(),
                signed_parts: None,
            })
        })
        .unwrap();
    let tools =
        json!([{"name": "tool", "description": "first", "input_schema": {"type": "object"}}]);
    f.runner
        .compaction_step(&key, "surface", Some(("system", &tools)), None, None)
        .await
        .unwrap();
    let row = opencode2_step("no-view", 10, 20, "stop", json!({"input": 11, "output": 7}));
    let queued = store_row(
        &f,
        &publisher,
        &key,
        "opencode2",
        (&run, "no-view", &row),
        None,
    )
    .await;
    let hints = steps(&queued);
    assert_eq!(hints.len(), 1);
    assert_eq!(hints[0].view_version, Some(0));
    assert_eq!(hints[0].signed_floor.as_deref(), Some("floor-entry"));
    let (tools_digest, system_digest) =
        crate::runner::step_events::causes::digests("system", &tools);
    assert_eq!(
        hints[0].tools_digest.as_deref(),
        Some(tools_digest.as_str())
    );
    assert_eq!(
        hints[0].system_digest.as_deref(),
        Some(system_digest.as_str())
    );
}

#[tokio::test]
async fn cause_account_ref_uses_only_the_matching_runs_routing_admission() {
    let f = fixture();
    let publisher = publisher(&f);
    let fake = crate::routing::tests::Fake::new();
    *fake.answer.lock().unwrap() = Ok(json!({"account": {"provider": "anthropic",
        "account_id": "synthetic-account", "credential_id": "synthetic-credential"}}));
    f.runner.set_routing(crate::routing::Relay::new(fake));
    let (key, run) = active_run(&f).await;
    assert!(matches!(
        f.runner
            .admit_account(&key, "anthropic", "claude-opus-4-5", None, None, false)
            .await,
        crate::routing::Admission::Chosen(_)
    ));
    let row = opencode2_step(
        "admitted",
        10,
        20,
        "stop",
        json!({"input": 11, "output": 7}),
    );
    let queued = store_row(
        &f,
        &publisher,
        &key,
        "opencode2",
        (&run, "admitted", &row),
        None,
    )
    .await;
    let hint = &steps(&queued)[0];
    assert_eq!(
        hint.account_ref.as_deref(),
        Some(
            cortexkit_role_llm_runner::step_events::account_ref(
                "synthetic-account",
                "synthetic-credential"
            )
            .as_str()
        )
    );
    assert!(!queued[0].body.contains("synthetic-account"));
    assert!(!queued[0].body.contains("synthetic-credential"));
    let mut other_route = opencode2_step(
        "unadmitted-route",
        10,
        20,
        "stop",
        json!({"input": 11, "output": 7}),
    );
    other_route["model"]["id"] = json!("unadmitted-model");
    let queued = store_row(
        &f,
        &publisher,
        &key,
        "opencode2",
        (&run, "unadmitted-route", &other_route),
        None,
    )
    .await;
    assert_eq!(steps(&queued)[0].account_ref, None);
}

#[tokio::test]
async fn cause_request_capture_is_host_specific_and_missing_after_restart() {
    for harness in ["opencode2", "pi", "claude-code"] {
        let (f, mut session, row, facts) = fixed_step(harness).await;
        let key = owner().session_ref().unwrap();
        let run = f.runner.active_run_id(&key).unwrap();
        session.lineage = f.runner.session(&key).unwrap().unwrap().lineage;
        f.runner.remember_step_causes(
            &key,
            &session,
            Some(("system", &json!([]))),
            Some(4),
            Some("floor".into()),
        );
        let causes = f
            .runner
            .store
            .step_causes
            .of(&key, &run, &session.lineage, u64::MAX)
            .unwrap_or_default();
        let captured = harness != "claude-code";
        assert_eq!(causes.view_version, captured.then_some(4), "{harness}");
        assert_eq!(
            causes.signed_floor.as_deref(),
            captured.then_some("floor"),
            "{harness}"
        );
        assert_eq!(causes.tools_digest.is_some(), harness != "claude-code");
        assert_eq!(causes.system_digest.is_some(), harness != "claude-code");
        if harness == "claude-code" {
            // Claude Code's are recorded where its gateway forwards the request.
            f.runner
                .remember_sent_request(&key, "system", &json!([]), Some(4));
            let sent = f
                .runner
                .store
                .step_causes
                .of(&key, &run, &session.lineage, u64::MAX)
                .unwrap();
            assert_eq!(sent.view_version, Some(4));
            let (tools, system) = crate::runner::step_events::causes::digests("system", &json!([]));
            assert_eq!(sent.tools_digest, Some(tools));
            assert_eq!(sent.system_digest, Some(system));
            f.runner.store.step_causes.forget(&key);
        }
        let notice = crate::runner::step_events::notice_with_switches(
            &session,
            None,
            &crate::runner::step_events::RecordedStep {
                lineage: &session.lineage,
                ordinal: 1,
                mid: "reply",
                run_id: &run,
                row: &row,
                facts: &facts,
            },
            None,
            true,
            false,
            causes,
        )
        .unwrap();
        let hint = decoded(&notice);
        assert_eq!(hint.view_version, captured.then_some(4));
        assert_eq!(hint.signed_floor.as_deref(), captured.then_some("floor"));
        f.runner.store.step_causes.forget(&key);
        let missing = f
            .runner
            .store
            .step_causes
            .of(&key, &run, &session.lineage, u64::MAX);
        assert_eq!(
            missing, None,
            "{harness}: no request snapshot after restart"
        );
    }
}

/// Synthetic reader samples are serialized by the same builder as live hints. The
/// OpenCode sample is the first step after a tools-only plan change.
#[tokio::test]
async fn cause_reader_vectors_match_each_hosts_exact_body() {
    let before = json!([{"name": "read", "description": "Read a synthetic entry", "input_schema": {"type": "object"}}]);
    let after = json!([]);
    let original = crate::runner::step_events::causes::digests("Synthetic system", &before);
    let changed = crate::runner::step_events::causes::digests("Synthetic system", &after);
    assert_ne!(original.0, changed.0);
    assert_eq!(original.1, changed.1);
    for harness in ["opencode2", "pi", "claude-code"] {
        let (_f, session, row, mut facts) = fixed_step(harness).await;
        if harness == "claude-code" {
            facts.host_message_id = Some("reply".into());
        }
        let cause = crate::runner::step_events::causes::Facts {
            account_ref: Some(cortexkit_role_llm_runner::step_events::account_ref(
                "synthetic-account",
                "synthetic-credential",
            )),
            view_version: (harness != "claude-code").then_some(7),
            tools_digest: (harness != "claude-code").then(|| changed.0.clone()),
            system_digest: (harness != "claude-code").then(|| changed.1.clone()),
            signed_floor: (harness != "claude-code").then(|| "previous-reply".into()),
        };
        let notice = crate::runner::step_events::notice_with_switches(
            &session,
            None,
            &crate::runner::step_events::RecordedStep {
                lineage: "lineage",
                ordinal: 1,
                mid: "reply",
                run_id: "run-1",
                row: &row,
                facts: &facts,
            },
            None,
            true,
            true,
            cause,
        )
        .unwrap();
        assert_eq!(
            decoded(&notice).view_version,
            (harness != "claude-code").then_some(7)
        );
        // Pi's body gained its stored zero counts after v1 was handed to readers, so it is
        // pinned by its own later set; v1 stays as those readers decoded it.
        let (vector, sums) = match harness {
            "opencode2" => (
                include_str!(
                    "../../../thalamus-harness-module/test-vectors/step-cause-v1/opencode2.json"
                ),
                include_str!(
                    "../../../thalamus-harness-module/test-vectors/step-cause-v1/SHA256SUMS"
                ),
            ),
            "pi" => (
                include_str!(
                    "../../../thalamus-harness-module/test-vectors/step-cause-pi-v2/pi.json"
                ),
                include_str!(
                    "../../../thalamus-harness-module/test-vectors/step-cause-pi-v2/SHA256SUMS"
                ),
            ),
            "claude-code" => (
                include_str!(
                    "../../../thalamus-harness-module/test-vectors/step-cause-v1/claude-code.json"
                ),
                include_str!(
                    "../../../thalamus-harness-module/test-vectors/step-cause-v1/SHA256SUMS"
                ),
            ),
            _ => unreachable!(),
        };
        assert_eq!(format!("{}\n", notice.body), vector, "{harness}");
        let expected = sums
            .lines()
            .find_map(|line| {
                let (digest, file) = line.split_once("  ")?;
                (file == format!("{harness}.json")).then_some(digest)
            })
            .expect("a checksum for each host");
        assert_eq!(
            cortexkit_role_llm_runner::content_digest::sha256_hex(vector.as_bytes()),
            expected
        );
    }
}

/// Claude Code's step body once its gateway records a request's cause facts: the same
/// members the other hosts' bodies carry, for Astrocyte to decode before it ships.
#[tokio::test]
async fn claude_code_cause_reader_vector_matches_its_exact_body() {
    let tools = json!([{"name": "read", "description": "Read a synthetic entry", "input_schema": {"type": "object"}}]);
    let (tools_digest, system_digest) =
        crate::runner::step_events::causes::digests("Synthetic system", &tools);
    let (_f, session, row, mut facts) = fixed_step("claude-code").await;
    facts.host_message_id = Some("reply".into());
    let cause = crate::runner::step_events::causes::Facts {
        account_ref: Some(cortexkit_role_llm_runner::step_events::account_ref(
            "synthetic-account",
            "synthetic-credential",
        )),
        view_version: Some(7),
        tools_digest: Some(tools_digest),
        system_digest: Some(system_digest),
        signed_floor: Some("previous-reply".into()),
    };
    let notice = crate::runner::step_events::notice_with_switches(
        &session,
        None,
        &crate::runner::step_events::RecordedStep {
            lineage: "lineage",
            ordinal: 1,
            mid: "reply",
            run_id: "run-1",
            row: &row,
            facts: &facts,
        },
        None,
        true,
        true,
        cause,
    )
    .unwrap();
    let vector = include_str!(
        "../../../thalamus-harness-module/test-vectors/step-cause-claude-code-v1/claude-code.json"
    );
    assert_eq!(format!("{}\n", notice.body), vector);
    let sums = include_str!(
        "../../../thalamus-harness-module/test-vectors/step-cause-claude-code-v1/SHA256SUMS"
    );
    assert_eq!(
        sums,
        format!(
            "{}  claude-code.json\n",
            cortexkit_role_llm_runner::content_digest::sha256_hex(vector.as_bytes())
        )
    );
}

#[tokio::test]
async fn message_id_off_is_byte_identical_for_every_host() {
    // The shipped default: this stops compiling if the switch is committed off.
    const { assert!(crate::runner::step_events::MESSAGE_ID) };
    let recorded = [
        (
            "opencode2",
            r#"{"runner":"thalamus-harness","session_ref":"195525b9a0da4dd28bb9ce4e999404ce","log_incarnation":"lineage","seq":1,"run_id":"run-1","step_id":"reply","attempt":1,"terminal_status":"completed","harness_step_ref":"reply","harness":"opencode2","session":"s1","provider":"anthropic","model":"claude-opus-4-5","input_tokens":11,"output_tokens":7,"finish_reason":"stop","started_at_ms":10,"finished_at_ms":20}"#,
        ),
        (
            "pi",
            r#"{"runner":"thalamus-harness","session_ref":"ea0ae29bb13b0fe0b53482b22a6fd57f","log_incarnation":"lineage","seq":1,"run_id":"run-1","step_id":"reply","attempt":1,"terminal_status":"completed","harness_step_ref":"pi:message:reply:1793787341765:anthropic:claude-opus-4-5:Some(11):Some(7):Some(900):Some(0)","harness":"pi","session":"s1","provider":"anthropic","model":"claude-opus-4-5","input_tokens":11,"cached_input_tokens":900,"cache_write_tokens":0,"output_tokens":7,"finish_reason":"stop","started_at_ms":1793787339000,"finished_at_ms":1793787341765}"#,
        ),
        (
            "claude-code",
            r#"{"runner":"thalamus-harness","session_ref":"cb2c568e869581765be4eac1746afc63","log_incarnation":"lineage","seq":1,"run_id":"run-1","step_id":"reply","attempt":1,"terminal_status":"completed","harness_step_ref":"reply","harness":"claude-code","session":"s1","provider":"anthropic","model":"claude-opus-4-5","input_tokens":11,"output_tokens":7,"started_at_ms":10,"finished_at_ms":20}"#,
        ),
    ];
    for (harness, expected) in recorded {
        let (_f, session, row, facts) = fixed_step(harness).await;
        let notice = fixed_notice(&session, &row, &facts, "reply", false);
        println!("BEFORE_{harness} {}", notice.body);
        assert_eq!(notice.body, expected, "{harness}");
    }
}

#[tokio::test]
async fn message_id_on_names_only_a_placed_reply_and_uses_contract_validation() {
    for harness in ["opencode2", "pi", "claude-code"] {
        let (_f, session, row, mut facts) = fixed_step(harness).await;
        for mid in ["x".to_owned(), "~".repeat(256)] {
            let notice = fixed_notice(&session, &row, &facts, &mid, true);
            assert_eq!(
                decoded(&notice).message_id.as_deref(),
                Some(mid.as_str()),
                "{harness}"
            );
        }
        for mid in ["", " ", "bad\nid", "é", &"x".repeat(257)] {
            let notice = fixed_notice(&session, &row, &facts, mid, true);
            assert_eq!(decoded(&notice).message_id, None, "{harness}: {mid:?}");
        }
        let notice = fixed_notice(&session, &row, &facts, "reply", true);
        println!("MESSAGE_ID_ON_{harness} {}", notice.body);
        facts.errored = true;
        assert_eq!(
            decoded(&fixed_notice(
                &session,
                &row,
                &facts,
                "error-placeholder",
                true
            ))
            .message_id,
            None
        );
    }
}

#[tokio::test]
async fn message_id_on_matches_opencode2_session_read() {
    let f = fixture();
    let publisher = Publisher::open(f.store.clone(), &crate::session_events::Unreported).unwrap();
    f.runner.set_step_publisher(publisher.clone());
    let (key, _) = active_run(&f).await;
    f.host.push(opencode2_step(
        "reply",
        10,
        20,
        "stop",
        json!({"input":11,"output":7}),
    ));
    f.host.stop_turn(&f.host.only());
    f.observe(&key).await;
    let page = f
        .call(
            &owner(),
            "session.read",
            json!({"from_ordinal":1,"limit":50}),
        )
        .await
        .unwrap();
    let reply = page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["mid"] == "reply")
        .unwrap();
    let queued = publisher.pending_for_test(3).await;
    let hints = steps(&queued);
    assert_eq!(hints.len(), 1);
    assert_eq!(hints[0].message_id.as_deref(), reply["mid"].as_str());
}

fn claude_key_notice(
    session: &SessionRecord,
    row: &Value,
    facts: &crate::runner::step_events::EntryFacts,
    key_on: bool,
) -> Option<Notice> {
    crate::runner::step_events::notice_with_switches(
        session,
        None,
        &crate::runner::step_events::RecordedStep {
            lineage: &session.lineage,
            ordinal: 1,
            mid: "reply",
            run_id: "run-1",
            row,
            facts,
        },
        None,
        false,
        key_on,
        crate::runner::step_events::causes::Facts::default(),
    )
}

#[tokio::test]
async fn claude_code_step_key_off_is_byte_identical() {
    let (_f, session, row, mut facts) = fixed_step("claude-code").await;
    facts.host_request_id = Some("req_reply".into());
    facts.host_message_id = Some("provider_reply".into());
    let notice = claude_key_notice(&session, &row, &facts, false).unwrap();
    assert_eq!(
        notice.body,
        r#"{"runner":"thalamus-harness","session_ref":"cb2c568e869581765be4eac1746afc63","log_incarnation":"lineage","seq":1,"run_id":"run-1","step_id":"reply","attempt":1,"terminal_status":"completed","harness_step_ref":"reply","harness":"claude-code","session":"s1","provider":"anthropic","model":"claude-opus-4-5","input_tokens":11,"output_tokens":7,"started_at_ms":10,"finished_at_ms":20}"#
    );
}

#[tokio::test]
async fn claude_code_step_key_on_uses_request_then_message_and_never_invents_one() {
    // The shipped default: this stops compiling if the switch is committed off.
    const { assert!(crate::claude_code::billing::STEP_KEY_AND_OWNER_SESSION) };
    let (_f, session, row, mut facts) = fixed_step("claude-code").await;
    facts.host_request_id = Some("req_reply".into());
    facts.host_message_id = Some("provider_reply".into());
    let keyed = claude_key_notice(&session, &row, &facts, true).unwrap();
    assert_eq!(
        decoded(&keyed).harness_step_ref.as_deref(),
        Some("req_reply")
    );
    println!("STEP_KEY_ON_claude-code {}", keyed.body);
    facts.host_request_id = None;
    let fallback = claude_key_notice(&session, &row, &facts, true).unwrap();
    assert_eq!(
        decoded(&fallback).harness_step_ref.as_deref(),
        Some("provider_reply")
    );
    let logs = Logs::default();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(logs.clone())
        .with_ansi(false)
        .finish();
    facts.host_message_id = None;
    {
        thalamus_harness_runner::tests::no_log_line_is_lost();
        let _logging = tracing::subscriber::set_default(subscriber);
        assert!(claude_key_notice(&session, &row, &facts, true).is_none());
    }
    let logged = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
    assert_eq!(logged.matches("WARN").count(), 1, "{logged}");
    assert!(
        logged.contains("session=s1") && logged.contains("mid=\"reply\""),
        "{logged}"
    );
    assert!(
        !logged.contains("content") && !logged.contains("provider_reply"),
        "{logged}"
    );
    for invalid in ["", " ", "req bad", "req\nbad", "req\u{7f}"] {
        facts.host_request_id = Some(invalid.into());
        facts.host_message_id = Some("provider_reply".into());
        assert!(
            claude_key_notice(&session, &row, &facts, true).is_none(),
            "{invalid:?}"
        );
    }
}

#[tokio::test]
async fn claude_code_failed_and_zero_usage_step_keys_keep_the_same_bytes() {
    let (_f, session, row, mut facts) = fixed_step("claude-code").await;
    for failed in [false, true] {
        if !failed {
            facts.usage = cortexkit_role_llm_runner::run::StepUsage::unreported();
            facts.usage.input_tokens = Some(0);
            facts.usage.output_tokens = Some(0);
        } else {
            facts.usage.input_tokens = Some(11);
            facts.usage.output_tokens = Some(7);
        }
        facts.errored = failed;
        facts.step_timing.as_mut().unwrap().ending = if failed {
            crate::bridge::shim_v4::StepEnding::Failed
        } else {
            crate::bridge::shim_v4::StepEnding::Completed
        };
        let off = claude_key_notice(&session, &row, &facts, false).unwrap();
        let on = claude_key_notice(&session, &row, &facts, true).unwrap();
        assert_eq!(on.body, off.body);
        assert_eq!(decoded(&on).harness_step_ref.as_deref(), Some("reply"));
        if failed {
            println!("FAILED_CLAUDE_STEP {}", on.body);
        }
    }
}

#[tokio::test]
async fn step_event_switches_are_independent_on_every_host() {
    for harness in ["opencode2", "pi", "claude-code"] {
        let (_f, session, row, mut facts) = fixed_step(harness).await;
        facts.host_request_id = Some("req_reply".into());
        facts.host_message_id = Some("provider_reply".into());
        for message_id in [false, true] {
            for key_on in [false, true] {
                let notice = crate::runner::step_events::notice_with_switches(
                    &session,
                    None,
                    &crate::runner::step_events::RecordedStep {
                        lineage: &session.lineage,
                        ordinal: 1,
                        mid: "reply",
                        run_id: "run-1",
                        row: &row,
                        facts: &facts,
                    },
                    None,
                    message_id,
                    key_on,
                    crate::runner::step_events::causes::Facts::default(),
                )
                .unwrap();
                let hint = decoded(&notice);
                assert_eq!(hint.message_id.as_deref(), message_id.then_some("reply"));
                let legacy =
                    crate::runner::step_events::harness_step_ref(harness, &row, "reply").unwrap();
                assert_eq!(
                    hint.harness_step_ref.as_deref(),
                    Some(if harness == "claude-code" && key_on {
                        "req_reply"
                    } else {
                        &legacy
                    })
                );
                if message_id && key_on {
                    println!("BOTH_ON_{harness} {}", notice.body);
                }
            }
        }
    }
}

#[tokio::test]
async fn host_step_ids_never_change_stored_entries_bodies_or_digests() {
    use crate::runner::store::{entry_codec, transcript::NewEntry, window::WindowInput};
    for harness in ["opencode2", "pi", "claude-code"] {
        let mut before = None;
        for ids_present in [false, true] {
            let (f, session, row, _) = fixed_step(harness).await;
            let raw = row.to_string();
            let codec = entry_codec::for_harness(harness).unwrap();
            let mut entry = entry_codec::decode_with_id(codec, &row, "reply");
            let digests = (entry.semantic_digest.clone(), entry.content_digest.clone());
            if ids_present {
                crate::runner::window_ingest::fill_step_facts(
                    &mut entry.run_facts,
                    &crate::bridge::shim_v4::StepFacts {
                        host_request_id: Some("req_not_stored".into()),
                        host_message_id: Some("msg_not_stored".into()),
                        ..Default::default()
                    },
                );
            }
            assert_eq!(entry.value.to_string(), raw);
            assert_eq!(
                (entry.semantic_digest.clone(), entry.content_digest.clone()),
                digests
            );
            let key = owner().session_ref().unwrap();
            f.runner
                .store
                .write(&key, |tx| {
                    tx.put_session(&session, 1_000_000)?;
                    tx.create_lineage(&session.lineage)?;
                    tx.ingest_decoded_window(
                        &session,
                        &[WindowInput {
                            entry: NewEntry {
                                raw: &raw,
                                written_at: 1000,
                                run_id: None,
                                delivered_as: None,
                                tag_rendered: false,
                            },
                            tags: &[],
                        }],
                        &[entry],
                        None,
                    )?;
                    Ok(())
                })
                .unwrap();
            let stored = f
                .runner
                .store
                .snapshot(&key, |tx| {
                    Ok((
                        tx.full_entry_index(&session.lineage)?.entries,
                        tx.entry_size(&session.lineage, 0)?,
                    ))
                })
                .unwrap();
            if let Some(before) = &before {
                assert_eq!(&stored, before, "{harness}");
            } else {
                before = Some(stored);
            }
        }
    }
}
