//! A Pi head on the module. Pi journal rows read through Pi's entry codec when its
//! batches are stored: when each row was written, whether a reply is
//! finished, and when a reply ended the model's loop. A send that waits for a tool
//! result, taken back or replaced while it waits and once a model request carried it
//! with that result. And the reads from the harness that an observation pass, a model
//! request's landing, `run.tool_calls` and a rewrite of the history make with the
//! session's lock released.
use crate::bridge::shim_v4::{Batch, Message, WindowIngest};
use crate::runner::*;
use crate::sqlite_integer::{read_u64, sql_i64};
use crate::RunnerAssembly;
use serde_json::json;
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::Arc;

/// 2026-10-31T10:00:00Z, in milliseconds since the epoch.
const TEN_O_CLOCK: u64 = 1_793_440_800_000;

/// The runner's clock, far before any Pi row's time.
const NOW: u64 = 1_000_000;

struct Rig {
    _dir: tempfile::TempDir,
    store: Arc<cortexkit_store::SqliteStore>,
    runner: Arc<Runner>,
    binding: Binding,
    reference: String,
}

impl Rig {
    /// A Pi head with an empty line, on a runner whose clock reads [`NOW`].
    async fn new() -> Self {
        Self::named("pi-rows").await
    }

    /// [`Self::new`], with its own session id, for a test whose session must not be
    /// shared with the other tests in this file running at the same time.
    async fn named(session: &str) -> Self {
        // A session admitted by a send, moved onto a Pi head in its own store.
        let template = stand_in::fixture();
        template
            .call(
                &stand_in::owner(),
                "session.send",
                json!({"prompt":"seed", "send_id":"pi-rows-template"}),
            )
            .await
            .unwrap();
        let mut record = template
            .runner
            .session(&stand_in::owner().session_ref().unwrap())
            .unwrap()
            .unwrap();
        let mut binding = stand_in::owner();
        binding.identity.harness = "pi".into();
        binding.identity.session = session.into();
        let reference = binding.session_ref().unwrap();
        record.harness = "pi".into();
        record.session = session.into();
        record.key = "pi-rows-head".into();
        record.launch.session_ref = reference.clone();
        let handle = record.host.as_mut().unwrap();
        handle.id = thalamus_harness::contract::SessionId("pi-rows".into());
        handle.host.harness = thalamus_harness::contract::HarnessIdentity::Pi;
        handle.native_id = thalamus_harness::contract::NativeSessionId("pi-rows".into());
        record.head = true;
        record.hosted_since = Some(NOW);
        record.compaction = None;
        drop(template);
        let dir = tempfile::tempdir().unwrap();
        let (store, ledger) = crate::tests::open(&dir.path().join("pi.db"));
        let host = Arc::new(crate::pi_head::PiHeadHost::new(ledger.clone()).unwrap());
        let runner = Runner::with_hosts_and_clock(
            store.clone(),
            crate::high_water::test_handle(&store),
            ledger,
            BTreeMap::from([("pi".into(), host.clone() as Arc<dyn host::Host>)]),
            None,
            Arc::new(|| NOW),
        )
        .unwrap();
        runner
            .store
            .write(&reference, |tx| tx.put_session(&record, NOW))
            .unwrap();
        host.attach(
            &record.key,
            &reference,
            thalamus_harness::contract::SessionId("pi-rows".into()),
            crate::pi_head::Model {
                model: crate::management::OpenModel {
                    provider: "p".into(),
                    id: "m".into(),
                },
                context_window: 200_000,
                max_output_tokens: Some(4096),
            },
        )
        .unwrap();
        Self {
            _dir: dir,
            store,
            runner,
            binding,
            reference,
        }
    }

    /// Send `rows` as one batch, and return the ids the runner stored, in order.
    async fn send(&self, rows: &[Value]) -> Vec<String> {
        let lineage = self
            .runner
            .session(&self.reference)
            .unwrap()
            .unwrap()
            .lineage;
        let ack = self
            .runner
            .batch(
                &self.reference,
                Batch {
                    historical: false,
                    lineage,
                    base: None,
                    steps: vec![],
                    refusal: None,
                    messages: rows
                        .iter()
                        .map(|row| Message {
                            mid: row["id"].as_str().unwrap().into(),
                            live: false,
                            point_read: false,
                            tag_rendered: Some(false),
                            digest: store::transcript::digest(row),
                            edit: None,
                            tags: vec![],
                            message: row.clone(),
                        })
                        .collect(),
                },
            )
            .await
            .unwrap_or_else(|refusal| panic!("the batch was refused: {refusal}"));
        ack.assigned.iter().map(|a| a.mid.clone()).collect()
    }

    async fn call(&self, method: &str, params: Value) -> Result<Value, Refusal> {
        let body = serde_json::to_vec(&json!({"method": method, "params": params})).unwrap();
        let reply = self.runner.dispatch(&self.binding, &body).await?;
        Ok(serde_json::from_str(&reply).unwrap())
    }

    /// The stored entry `mid` on the session's current line.
    fn entry(&self, mid: &str) -> store::entries::Entry {
        let lineage = self
            .runner
            .session(&self.reference)
            .unwrap()
            .unwrap()
            .lineage;
        self.runner
            .store
            .snapshot(&self.reference, |tx| tx.entry_index_by_mid(&lineage, mid))
            .unwrap()
            .unwrap_or_else(|| panic!("{mid} isn't stored"))
    }
}

/// A Pi message entry written `second` seconds after ten o'clock. An assistant reply is
/// finished when `stop` names how its step ended, and still being written without one.
fn row(id: &str, role: &str, second: u32, stop: Option<&str>) -> Value {
    let mut message = json!({"role": role, "content": [{"type": "text", "text": id}]});
    if let Some(stop) = stop {
        message["stopReason"] = json!(stop);
    }
    json!({"type": "message", "id": id, "parentId": null,
        "timestamp": format!("2026-10-31T10:00:{second:02}.000Z"), "message": message})
}

#[tokio::test]
async fn a_listed_pi_head_is_quiescent_after_late_tool_controls() {
    use crate::bridge::shim_v4::{EventBatch, PI_OPEN};
    use crate::pi_head::open::tests as open_tests;
    use std::io::Write;

    let fixture = open_tests::fixture();
    let session = "pi-head-late-controls";
    let owner = open_tests::head_binding(session, "prefrontal-core");
    let reference = owner.session_ref().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("session.jsonl");
    let header = json!({"type":"session","version":3,"id":session,"cwd":crate::tests::absolute_path("/project")});
    std::fs::write(&file, format!("{header}\n")).unwrap();
    let pi = crate::pi_hosted::rpc::tests::FakePi::start();
    let launch = "late-controls-head";
    let _attach = open_tests::host(&fixture).host_pi(launch, file.clone(), pi.rpc.clone());
    let (status, opened) = fixture.endpoint.exchange(open_tests::boot(&fixture), PI_OPEN, json!({
        "protocol_version":4,"request_id":uuid::Uuid::new_v4(),"session_id":session,
        "session_file":file,"cwd":crate::tests::absolute_path("/project"),"launch":launch,"pi_version":crate::pi_head::open::SUPPORTED_PI_VERSIONS[0],
        "model":{"provider":"test","id":"pi-model","context_window":1000,"max_output_tokens":200},
    })).await;
    assert_eq!(status.as_u16(), 200, "{opened}");
    let runner = open_tests::runner(&fixture);
    assert!(runner.session(&reference).unwrap().unwrap().head);
    let plan = open_tests::head_plan(false, false, false);
    let identity = plan::identity(plan.as_object().unwrap()).unwrap();
    open_tests::call_as(
        &runner,
        &owner,
        "session.adopt",
        json!({"send_id":format!("adopt:{identity}"),"plan":plan}),
    )
    .await
    .unwrap();

    let now = crate::now().0;
    let at = |offset| store::entry_codec::pi::timestamp(now + offset);
    let mut prompt = row("u1", "user", 1, None);
    prompt["timestamp"] = json!(at(1));
    let mut reply = row("a1", "assistant", 2, Some("toolUse"));
    reply["timestamp"] = json!(at(2));
    reply["parentId"] = json!("u1");
    reply["message"]["content"] =
        json!([{"type":"toolCall","id":"call_1","name":"read","arguments":{}}]);
    let result = json!({"type":"message","id":"r1","parentId":"a1","timestamp":at(3),
        "message":{"role":"toolResult","toolCallId":"call_1","toolName":"read","content":[],"isError":false}});
    let mut journal = std::fs::OpenOptions::new()
        .append(true)
        .open(&file)
        .unwrap();
    writeln!(journal, "{prompt}\n{reply}\n{result}").unwrap();
    fixture.endpoint.take_in(&reference, false).await.unwrap();
    let active = runner
        .active_run_id(&reference)
        .expect("Pi is still answering the turn");
    runner
        .ingest_events(
            &reference,
            EventBatch {
                batch: vec![
                    json!({"kind":"control","event":{"type":"tool_started","mid":"a1",
                "tool_call_id":"call_1","name":"read","arguments":{}}}),
                    json!({"kind":"control","event":{"type":"tool_finished","mid":"a1",
                "tool_call_id":"call_1","outcome":"ok"}}),
                ],
                gap: false,
            },
        )
        .await
        .unwrap();
    let mut answer = row("final", "assistant", 4, Some("stop"));
    answer["timestamp"] = json!(at(4));
    answer["parentId"] = json!("r1");
    writeln!(journal, "{answer}").unwrap();
    fixture.endpoint.take_in(&reference, false).await.unwrap();
    runner.host_reported(&reference).await;
    let end = open_tests::run_end(&runner, &owner, &json!(active)).await;
    assert_eq!(end["state"], "completed", "{end}");

    let mut updated_plan = open_tests::head_plan(false, false, false);
    updated_plan["system_text_items"][0]["params"]["role"] = json!("reviewer");
    let refresh = open_tests::call_as(
        &runner,
        &owner,
        "session.refresh",
        json!({
            "plan":updated_plan,"policy":"immediately","generation":1,
        }),
    )
    .await
    .unwrap();
    assert_eq!(
        refresh["run_in_progress"], false,
        "late tool controls left the Pi head busy: {refresh}"
    );
    assert!(runner.quiescent(&reference));
}

#[tokio::test]
async fn a_completed_pi_run_never_falls_back_to_its_prompt() {
    let rig = Rig::named("pi-final-without-host-row").await;
    let lineage = rig.runner.session(&rig.reference).unwrap().unwrap().lineage;
    let run_id = "pi-final-without-host-row";
    rig.runner
        .store
        .write(&rig.reference, |tx| {
            let run: RunRecord = serde_json::from_value(json!({
                "run_id":run_id,"lineage":lineage,"send_id":"","state":"active",
                "start_message":"pi-prompt"
            }))
            .unwrap();
            tx.put_run_state(run_id, &run)?;
            tx.bind_mid_owner("pi-prompt", run_id, None)
        })
        .unwrap();
    rig.send(&[row("pi-prompt", "user", 1, None)]).await;
    rig.runner
        .store
        .write(&rig.reference, |tx| {
            assert!(tx
                .run_facts(&lineage, run_id)?
                .is_some_and(|facts| facts.start.is_some()));
            Ok(())
        })
        .unwrap();
    rig.runner
        .store
        .write(&rig.reference, |tx| {
            let mut run: RunRecord = tx.run_state(run_id)?.unwrap();
            run.state = "completed".into();
            run.ended_at = Some(TEN_O_CLOCK + 2_000);
            tx.put_run_state(run_id, &run)
        })
        .unwrap();

    let result = rig
        .call("run.result", json!({"run_id":run_id}))
        .await
        .unwrap();
    assert_eq!(result["final_message"]["text"], "", "{result}");
    assert_eq!(result["usage"]["steps"], 0);
    assert_eq!(result["usage"]["unreported_steps"], 0);
    let head = rig.call("session.head", json!({})).await.unwrap();
    assert!(head["usage"].is_null(), "{head}");
    crate::runner::tests::record_host_parity_sample("pi-run-result.json", &result);
    assert_ne!(result["final_message"]["mid"], "pi-prompt");
    assert!(
        result["final_message"]["mid"]
            .as_str()
            .unwrap()
            .starts_with("thalamus-final-"),
        "a new seal records the answer instead of using the legacy fallback: {result}"
    );
    let read = rig
        .call("session.read", json!({"from_ordinal":1,"limit":10}))
        .await
        .unwrap();
    let final_entry = read["messages"].as_array().unwrap().last().unwrap();
    assert_eq!(final_entry["role"], "assistant", "{read}");
    assert_eq!(final_entry["message"]["message"]["content"], json!([]));
    assert_eq!(result["final_message"]["mid"], final_entry["mid"]);
    let stored = rig.entry(final_entry["mid"].as_str().unwrap());
    assert_eq!(stored.origin, "runner");
    assert!(
        !stored.raw.is_empty(),
        "the runner holds its own entry body"
    );
}

/// Pi's own empty reply has the same empty content as a runner stand-in, but keeps its
/// native id and host origin. It is still a real, unreported model step.
#[tokio::test]
async fn a_pi_native_empty_reply_is_not_a_runner_stand_in() {
    let rig = Rig::named("pi-native-empty-reply").await;
    let lineage = rig.runner.session(&rig.reference).unwrap().unwrap().lineage;
    let run_id = "pi-native-empty-reply";
    rig.runner
        .store
        .write(&rig.reference, |tx| {
            let run: RunRecord = serde_json::from_value(json!({
                "run_id":run_id,"lineage":lineage,"send_id":"","state":"active",
                "start_message":"pi-native-empty-prompt"
            }))
            .unwrap();
            tx.put_run_state(run_id, &run)?;
            tx.bind_mid_owner("pi-native-empty-prompt", run_id, None)?;
            tx.bind_mid_owner("pi-native-empty-answer", run_id, None)
        })
        .unwrap();
    let mut answer = row("pi-native-empty-answer", "assistant", 2, Some("stop"));
    answer["message"]["content"] = json!([]);
    rig.send(&[row("pi-native-empty-prompt", "user", 1, None), answer])
        .await;
    rig.runner
        .store
        .write(&rig.reference, |tx| {
            let mut run: RunRecord = tx.run_state(run_id)?.unwrap();
            assert!(tx
                .run_facts(&lineage, run_id)?
                .is_some_and(|facts| facts.final_assistant.is_some()));
            run.state = "completed".into();
            run.ended_at = Some(TEN_O_CLOCK + 3_000);
            tx.put_run_state(run_id, &run)
        })
        .unwrap();
    let result = rig
        .call("run.result", json!({"run_id":run_id}))
        .await
        .unwrap();
    assert_eq!(result["final_message"]["mid"], "pi-native-empty-answer");
    assert_eq!(result["final_message"]["text"], "");
    assert_eq!(result["usage"]["steps"], 1);
    assert_eq!(result["usage"]["unreported_steps"], 1);
    let read = rig
        .call(
            "session.read",
            json!({"from_ordinal":1,"limit":10,"include_display_facts":true}),
        )
        .await
        .unwrap();
    let entry = read["messages"].as_array().unwrap().last().unwrap();
    assert_eq!(entry["mid"], "pi-native-empty-answer");
    assert_eq!(entry["role"], "assistant");
    assert_eq!(entry["message"]["message"]["content"], json!([]));
    assert!(entry["message"].get("cortexkit_runner_entry").is_none());
    assert!(entry.get("runner_entry").is_none());
    assert_eq!(rig.entry("pi-native-empty-answer").origin, "host");
    let history = rig
        .call(
            "session.history",
            json!({"from_mid":entry["mid"],"limit":1,"form":"display"}),
        )
        .await
        .unwrap();
    let display = &history["messages"][0];
    assert_eq!(display["mid"], entry["mid"]);
    assert_eq!(display["row"]["text"], "");
    assert!(display["row"].get("runner_entry").is_none());
    crate::runner::tests::record_runner_entry_sample("pi-native-read-entry.json", entry);
    crate::runner::tests::record_runner_entry_sample("pi-native-display-entry.json", display);
    crate::runner::tests::record_host_parity_sample(
        "pi-session-read-display-empty-native.json",
        &read,
    );
}

#[tokio::test]
async fn step_message_id_matches_the_pi_reply_served_by_session_read() {
    let rig = Rig::new().await;
    let mut reply = row("pi-reply", "assistant", 2, Some("stop"));
    reply["message"]["provider"] = json!("probe");
    reply["message"]["model"] = json!("probe");
    reply["message"]["timestamp"] = json!(TEN_O_CLOCK + 1_000);
    reply["message"]["usage"] = json!({"input": 11, "output": 7});
    rig.send(&[reply.clone()]).await;
    let page = rig
        .call("session.read", json!({"from_ordinal": 0, "limit": 50}))
        .await
        .unwrap();
    let served = page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["mid"] == "pi-reply")
        .unwrap();
    let session = rig.runner.session(&rig.reference).unwrap().unwrap();
    let facts = store::entry_codec::for_harness("pi")
        .unwrap()
        .decode(&reply)
        .run_facts;
    let notice = crate::runner::step_events::notice(
        &session,
        None,
        &crate::runner::step_events::RecordedStep {
            lineage: &session.lineage,
            ordinal: 0,
            mid: "pi-reply",
            run_id: "run",
            row: &reply,
            facts: &facts,
        },
        None,
    )
    .unwrap();
    let hint = cortexkit_role_llm_runner::step_events::decode_step_finished(
        &notice.subject_for("acme", crate::MODULE_ID).unwrap(),
        notice.body.as_bytes(),
    )
    .unwrap();
    assert_eq!(hint.message_id.as_deref(), served["mid"].as_str());
}

/// A Pi row is stored as written when Pi wrote it, the time its own `timestamp` names,
/// not when the runner received it.
#[tokio::test]
async fn a_pi_row_is_stored_at_the_time_pi_wrote_it() {
    let rig = Rig::new().await;
    assert_eq!(rig.send(&[row("u1", "user", 1, None)]).await, ["u1"]);
    assert_eq!(rig.entry("u1").written_at, TEN_O_CLOCK + 1000);
}

/// On a Pi head, a turn the person types after the model's reply ended its loop starts a
/// run of its own; it doesn't join the run the earlier turn started.
#[tokio::test]
async fn a_turn_typed_after_a_pi_reply_ended_the_loop_starts_a_new_run() {
    let rig = Rig::new().await;
    let rows = [
        row("u1", "user", 1, None),
        row("a1", "assistant", 2, Some("stop")),
        row("u2", "user", 3, None),
    ];
    assert_eq!(rig.send(&rows).await, ["u1", "a1", "u2"]);
    let first = rig.entry("u1").run_id.expect("u1 started a run");
    let second = rig.entry("u2").run_id.expect("u2 has a run");
    assert_ne!(first, second, "the second turn joined the first turn's run");
}

/// A send that waits for the run's next tool result, under dedupe key `k`, with the
/// window state built once it waits, as the extension's bridge builds it. Returns its
/// key: the runner keys each send it admits by its sender too.
async fn waiting_for_a_result(rig: &Rig, send_id: &str) -> String {
    rig.call(
        "session.send",
        json!({"prompt": format!("{send_id} says"), "send_id": send_id,
            "delivery": ["tool_result"], "dedupe_key": "k"}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("{send_id} was refused: {refusal:?}"));
    rig.runner.open(&rig.reference).await.unwrap();
    json!(["prefrontal-core", send_id]).to_string()
}

fn send_record(rig: &Rig, key: &str) -> SendRecord {
    rig.runner
        .store
        .read(&rig.reference, |tx| tx.send(key))
        .unwrap()
        .unwrap_or_else(|| panic!("no send {key}"))
}

/// Take back send `key` through the runner's `session.retract` handler, called directly:
/// a Pi head doesn't serve that op, so no Pi client reaches it today, and these calls
/// only guard the handler for a host that does.
async fn retract(rig: &Rig, key: &str) -> Value {
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        rig.runner
            .retract(&rig.binding, &json!({"submission_id": key})),
    )
    .await
    .expect("the retraction waited for an acknowledgement no host sends")
    .unwrap()
}

/// A person's turn the model is answering with a call to `read` (`call_1`), whose result
/// Pi has stored: the run is active, and its next model request carries that result.
async fn running_with_a_result(rig: &Rig) {
    let mut asked = row("a1", "assistant", 2, Some("toolUse"));
    asked["message"]["content"] = json!([{"type": "toolCall", "id": "call_1", "name": "read",
        "arguments": {}}]);
    let result = json!({"type": "message", "id": "r1", "parentId": "a1",
        "timestamp": "2026-10-31T10:00:03.000Z",
        "message": {"role": "toolResult", "toolCallId": "call_1", "toolName": "read",
            "content": [{"type": "text", "text": "read"}], "isError": false}});
    rig.send(&[row("u1", "user", 1, None), asked, result]).await;
}

#[tokio::test]
async fn pi_lists_a_pending_plan_removal_as_refused() {
    let rig = Rig::new().await;
    let mut asked = row("a1", "assistant", 2, Some("toolUse"));
    asked["message"]["content"] = json!([
        {"type": "toolCall", "id": "removed", "name": "read", "arguments": {"filePath": "/one"}},
        {"type": "toolCall", "id": "dispatched", "name": "read", "arguments": {"filePath": "/two"}}
    ]);
    let result = |mid: &str, id: &str, second: u32| {
        json!({"type": "message", "id": mid, "parentId": "a1",
            "timestamp": format!("2026-10-31T10:00:{second:02}.000Z"),
            "message": {"role": "toolResult", "toolCallId": id, "toolName": "read",
                "content": [{"type": "text", "text": "Tool \"read\" is no longer available. Do not call it."}],
                "isError": true}})
    };
    // The same text from a dispatched provider is an execution error, not a gate refusal.
    rig.runner
        .store
        .write(&rig.reference, |tx| {
            tx.record_call_dispatch("pi-rows/a1/dispatched", "aft", "0.1.0")
        })
        .unwrap();
    rig.send(&[
        row("u1", "user", 1, None),
        asked,
        result("r1", "removed", 3),
        result("r2", "dispatched", 4),
    ])
    .await;
    let run = rig.entry("u1").run_id.unwrap();
    let page = rig
        .call("run.tool_calls", json!({"run_id": run}))
        .await
        .unwrap();
    let refused = &page["calls"][0];
    assert_eq!(refused["outcome"], "refused", "{page}");
    assert!(refused.get("dispatched_to").is_none(), "{refused}");
    assert_eq!(refused["args"], json!({"filePath": "/one"}));
    assert_eq!(refused["result_ordinal"], rig.entry("r1").ordinal);
    let sent = &page["calls"][1];
    assert_eq!(sent["outcome"], "failed", "{page}");
    assert_eq!(sent["dispatched_to"], "aft", "{sent}");
}

/// A send waiting for a tool result is taken back at once: no host acknowledges a
/// withdrawal, so the runner never waits for one. A Pi head serves no `session.retract`,
/// so this guards the handler only (see [`retract`]).
#[tokio::test]
async fn a_send_waiting_for_a_tool_result_is_taken_back_at_once() {
    let rig = Rig::new().await;
    running_with_a_result(&rig).await;
    let waiting = waiting_for_a_result(&rig, "later").await;
    assert_eq!(retract(&rig, &waiting).await, json!("retracted"));
    assert_eq!(send_record(&rig, &waiting).state, SendState::Retracted);
}

/// A send waiting for a tool result is replaced by its sender's next send under the
/// same dedupe key.
#[tokio::test]
async fn a_send_waiting_for_a_tool_result_is_replaced_by_its_senders_next() {
    let rig = Rig::new().await;
    running_with_a_result(&rig).await;
    let first = waiting_for_a_result(&rig, "first").await;
    let second = waiting_for_a_result(&rig, "second").await;
    assert_eq!(send_record(&rig, &first).state, SendState::Superseded);
    assert_eq!(send_record(&rig, &second).state, SendState::Accepted);
}

/// A send that rode a tool result the model was sent stays delivered: a later send under
/// its dedupe key doesn't replace it, and taking it back (the handler alone, as a Pi
/// head serves no `session.retract`) answers that it started.
#[tokio::test]
async fn a_send_that_rode_a_tool_result_stays_delivered() {
    let rig = Rig::new().await;
    running_with_a_result(&rig).await;
    let rode = waiting_for_a_result(&rig, "rode").await;
    // The model request carrying `call_1`'s result carries the send, and the step's
    // answer names it.
    rig.runner
        .land_request_rides(&rig.reference, None)
        .await
        .unwrap();
    let plan = rig.runner.request_ride_plan(&rig.reference).unwrap();
    assert!(
        serde_json::to_string(&plan).unwrap().contains("rode says"),
        "the send didn't ride: {plan:?}"
    );
    let delivered = send_record(&rig, &rode)
        .delivered
        .expect("the ride is recorded");
    assert!(delivered.is_delivered(), "{delivered:?}");
    waiting_for_a_result(&rig, "next").await;
    let after = send_record(&rig, &rode);
    assert_eq!(after.state, SendState::Accepted);
    assert_eq!(after.delivered, Some(delivered));
    assert_eq!(retract(&rig, &rode).await, json!("already_started"));
}

/// A stand-in for a Pi head's journal, serving the rows it holds by id. Once [`Self::block`]
/// is called, each read that awaits it waits until [`Self::release`], as a harness store
/// that is slow to answer, or an OpenCode 2 server that doesn't answer, would make it wait.
struct SlowJournal {
    rows: std::sync::Mutex<std::collections::HashMap<String, Value>>,
    reads: std::sync::atomic::AtomicU64,
    blocking: std::sync::atomic::AtomicBool,
    /// Signalled when a read starts waiting.
    entered: Arc<tokio::sync::Notify>,
    /// Closed once the waiting reads may answer.
    released: Arc<tokio::sync::Semaphore>,
}

impl SlowJournal {
    fn new() -> Self {
        Self {
            rows: Default::default(),
            reads: Default::default(),
            blocking: Default::default(),
            entered: Default::default(),
            released: Arc::new(tokio::sync::Semaphore::new(0)),
        }
    }

    fn block(&self) {
        self.blocking
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    fn release(&self) {
        self.released.close();
    }

    fn served(&self, mids: &[&str]) -> std::collections::HashMap<String, Value> {
        self.reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let rows = self.rows.lock().unwrap();
        mids.iter()
            .filter_map(|mid| Some(((*mid).to_owned(), rows.get(*mid)?.clone())))
            .collect()
    }
}

impl store::harness_content::HarnessContent for SlowJournal {
    fn messages(&self, mids: &[&str]) -> Result<std::collections::HashMap<String, Value>, String> {
        Ok(self.served(mids))
    }

    fn messages_later(
        &self,
        mids: Vec<String>,
    ) -> futures_util::future::BoxFuture<
        'static,
        Result<std::collections::HashMap<String, Value>, String>,
    > {
        let served = self.served(&mids.iter().map(String::as_str).collect::<Vec<_>>());
        let wait = self
            .blocking
            .load(std::sync::atomic::Ordering::SeqCst)
            .then(|| (self.entered.clone(), self.released.clone()));
        Box::pin(async move {
            if let Some((entered, released)) = wait {
                entered.notify_one();
                // Answers once the semaphore is closed.
                let _ = released.acquire().await;
            }
            Ok(served)
        })
    }

    fn profile(&self) -> &'static str {
        crate::compaction::PI_SERIALIZER_PROFILE
    }
}

/// [`running_with_a_result`] on a head whose messages are read back from the returned
/// journal, which answers at once until [`slow_down`]: the runner keeps only an index row
/// for each message, as for any host whose store it knows.
async fn running_on_a_journal(rig: &Rig) -> Arc<SlowJournal> {
    let journal = Arc::new(SlowJournal::new());
    rig.runner
        .store
        .write(&rig.reference, |tx| {
            tx.put_content_locator(&store::harness_content::ContentLocator::Pi {
                file: "pi-rows.jsonl".into(),
                session: "pi-rows".into(),
            })
        })
        .unwrap();
    rig.runner
        .store
        .install_test_reader(&rig.reference, journal.clone());
    let mut asked = row("a1", "assistant", 2, Some("toolUse"));
    asked["message"]["content"] = json!([{"type": "toolCall", "id": "call_1", "name": "read",
        "arguments": {}}]);
    let result = json!({"type": "message", "id": "r1", "parentId": "a1",
        "timestamp": "2026-10-31T10:00:03.000Z",
        "message": {"role": "toolResult", "toolCallId": "call_1", "toolName": "read",
            "content": [{"type": "text", "text": "read"}], "isError": false}});
    let rows = [row("u1", "user", 1, None), asked, result];
    journal.rows.lock().unwrap().extend(
        rows.iter()
            .map(|row| (row["id"].as_str().unwrap().to_owned(), row.clone())),
    );
    rig.send(&rows).await;
    assert!(
        rig.entry("a1").raw.is_empty(),
        "the runner kept the reply's body, so no read of it reaches the journal"
    );
    journal
}

/// Forget the bodies read so far, so the next read of a reply goes to `journal`, and make
/// `journal` hold each read until it is released.
fn slow_down(rig: &Rig, journal: &Arc<SlowJournal>) {
    rig.runner.forget_cached_bodies(&rig.reference);
    rig.runner
        .store
        .install_test_reader(&rig.reference, journal.clone());
    journal.block();
}

/// Run `work` in the background while `journal` holds the first harness read it makes,
/// and run `meanwhile` (another request's write, say) while that read waits. Answers
/// whether the session's lock could be taken then, and what `work` answered once the
/// read was released.
async fn while_the_harness_reads<T: Send + 'static>(
    rig: &Rig,
    journal: &SlowJournal,
    work: impl std::future::Future<Output = T> + Send + 'static,
    meanwhile: impl FnOnce(&Rig),
) -> (bool, T) {
    let working = tokio::spawn(work);
    tokio::time::timeout(
        std::time::Duration::from_secs(10),
        journal.entered.notified(),
    )
    .await
    .expect("the work never read a message from the harness");
    let free = rig.runner.try_lock(&rig.reference).is_some();
    meanwhile(rig);
    journal.release();
    let answer = tokio::time::timeout(std::time::Duration::from_secs(10), working)
        .await
        .expect("the work didn't finish once the harness answered")
        .unwrap();
    (free, answer)
}

/// Observe the session in the background while `journal` holds the first harness read
/// the pass makes, and say whether the session's lock could be taken while it waited.
async fn lock_free_while_the_harness_reads(rig: &Rig, journal: &SlowJournal) -> bool {
    let runner = rig.runner.clone();
    let reference = rig.reference.clone();
    let observing = async move { runner.observe(&reference).await };
    while_the_harness_reads(rig, journal, observing, |_| {})
        .await
        .0
}

/// A write another request makes to the session while a read waits: an event appended to
/// its log, which changes the version a released lock is checked against.
fn written_elsewhere(rig: &Rig) {
    rig.runner
        .store
        .write(&rig.reference, |tx| {
            tx.event(json!({"event": "written_elsewhere"}));
            Ok(())
        })
        .unwrap();
}

/// An observation pass reads the active run's newest reply back from the harness with the
/// session's lock released: a harness that is slow to answer, such as the OpenCode 2
/// server every session shares, doesn't hold up every request that needs the lock.
#[tokio::test]
async fn a_pass_reads_the_runs_reply_from_the_harness_without_the_sessions_lock() {
    let rig = Rig::new().await;
    let journal = running_on_a_journal(&rig).await;
    slow_down(&rig, &journal);
    assert!(
        lock_free_while_the_harness_reads(&rig, &journal).await,
        "the session's lock was held while the harness was read"
    );
}

/// The same for the read of the newest reply that decides whether a send waiting for a
/// tool result is due, which the pass makes before it reads the run's reply.
#[tokio::test]
async fn a_pass_reads_whether_a_tool_result_is_due_without_the_sessions_lock() {
    let rig = Rig::new().await;
    let journal = running_on_a_journal(&rig).await;
    waiting_for_a_result(&rig, "later").await;
    slow_down(&rig, &journal);
    assert!(
        lock_free_while_the_harness_reads(&rig, &journal).await,
        "the session's lock was held while the harness was read"
    );
}

/// A message of a batch, as the extension's bridge hands `row` over.
fn message(row: &Value) -> Message {
    Message {
        mid: row["id"].as_str().unwrap().into(),
        live: false,
        point_read: false,
        tag_rendered: Some(false),
        digest: store::transcript::digest(row),
        edit: None,
        tags: vec![],
        message: row.clone(),
    }
}

/// Landing the sends waiting for the request's tool results, as the module does when Pi
/// asks before each model request (`Runner::land_request_rides`).
fn landing(
    rig: &Rig,
) -> impl std::future::Future<Output = Result<(), crate::Error>> + Send + 'static {
    let runner = rig.runner.clone();
    let reference = rig.reference.clone();
    async move { runner.land_request_rides(&reference, None).await }
}

/// The run's tool calls, as `run.tool_calls` serves them for `run`.
fn listing(
    rig: &Rig,
    run: &str,
) -> impl std::future::Future<Output = Result<Value, Refusal>> + Send + 'static {
    let runner = rig.runner.clone();
    let binding = rig.binding.clone();
    let body = serde_json::to_vec(&json!({"method": "run.tool_calls", "params": {"run_id": run}}))
        .unwrap();
    async move {
        let reply = runner.dispatch(&binding, &body).await?;
        Ok(serde_json::from_str::<Value>(&reply).unwrap())
    }
}

/// The host's rewrite after the first entry, with copying forced: `u1` survives and a
/// new reply `a2`, which `journal` holds too, follows it in the same write. A cut in place
/// reads no kept bodies, so only a copy exercises the body read with the lock released.
fn copy_after_the_first(
    rig: &Rig,
    journal: &SlowJournal,
) -> impl std::future::Future<Output = Result<crate::bridge::shim_v4::BatchAck, &'static str>>
       + Send
       + 'static {
    let rewritten = row("a2", "assistant", 4, Some("stop"));
    journal
        .rows
        .lock()
        .unwrap()
        .insert("a2".into(), rewritten.clone());
    let runner = rig.runner.clone();
    let reference = rig.reference.clone();
    let lineage = runner.session(&reference).unwrap().unwrap().lineage;
    async move {
        let mut batch = Batch {
            historical: false,
            lineage,
            base: None,
            steps: vec![],
            refusal: None,
            messages: vec![message(&rewritten)],
        };
        let read_at = runner.dispatch_mark();
        let mut guard = Some(runner.bridge_lock(&reference).await?);
        let rewrite = crate::runner::lineage::PrefixRewrite {
            count: 1,
            earlier_ids: Default::default(),
        };
        runner
            .batch_locked_attempt(
                &reference,
                &mut batch,
                Some(crate::runner::window_ingest::Observe::Default),
                &mut guard,
                Some((
                    &rewrite,
                    crate::runner::lineage::Retry {
                        force_copy: true,
                        ..Default::default()
                    },
                )),
                read_at,
            )
            .await
    }
}

/// How many times the session's log says `send` was delivered.
fn deliveries(rig: &Rig, send: &str) -> usize {
    rig.runner
        .event_log(&rig.reference)
        .iter()
        .filter(|event| event["event"] == "delivered" && event["send_id"] == send)
        .count()
}

/// A model request's landing reads the reply whose tool results it carries back from the
/// harness with the session's lock released.
#[tokio::test]
async fn a_landing_reads_the_carrying_reply_from_the_harness_without_the_sessions_lock() {
    let rig = Rig::new().await;
    let journal = running_on_a_journal(&rig).await;
    let rode = waiting_for_a_result(&rig, "rode").await;
    slow_down(&rig, &journal);
    let (free, landed) = while_the_harness_reads(&rig, &journal, landing(&rig), |_| {}).await;
    assert!(
        free,
        "the session's lock was held while the harness was read"
    );
    landed.unwrap();
    assert_eq!(deliveries(&rig, &rode), 1);
}

/// A landing whose session changed while the harness answered landed nothing, so it runs
/// again under the lock, and the send is delivered exactly once.
#[tokio::test]
async fn a_landing_that_finds_the_session_changed_runs_again_and_lands_once() {
    let rig = Rig::new().await;
    let journal = running_on_a_journal(&rig).await;
    let rode = waiting_for_a_result(&rig, "rode").await;
    slow_down(&rig, &journal);
    let (_, landed) =
        while_the_harness_reads(&rig, &journal, landing(&rig), written_elsewhere).await;
    landed.unwrap();
    assert_eq!(deliveries(&rig, &rode), 1);
    let delivered = send_record(&rig, &rode)
        .delivered
        .expect("the landing is recorded");
    assert!(delivered.is_delivered(), "{delivered:?}");
}

/// `run.tool_calls` reads the run's messages back from the harness with the session's lock
/// released. The observation it starts with finds the run's reply among the bodies read
/// lately, so the first read the harness answers is the run's.
#[tokio::test]
async fn run_tool_calls_reads_the_runs_messages_without_the_sessions_lock() {
    let rig = Rig::new().await;
    let journal = running_on_a_journal(&rig).await;
    let run = rig.entry("u1").run_id.expect("u1 started a run");
    journal.block();
    let (free, page) = while_the_harness_reads(&rig, &journal, listing(&rig, &run), |_| {}).await;
    assert!(
        free,
        "the session's lock was held while the harness was read"
    );
    let page = page.unwrap();
    assert!(page.to_string().contains("call_1"), "{page}");
}

/// A `run.tool_calls` read whose session changed while the harness answered wrote
/// nothing, so it reads again under the lock and answers the page.
#[tokio::test]
async fn run_tool_calls_that_find_the_session_changed_read_again() {
    let rig = Rig::new().await;
    let journal = running_on_a_journal(&rig).await;
    let run = rig.entry("u1").run_id.expect("u1 started a run");
    journal.block();
    let (_, page) =
        while_the_harness_reads(&rig, &journal, listing(&rig, &run), written_elsewhere).await;
    let page = page.unwrap();
    assert!(page.to_string().contains("call_1"), "{page}");
}

/// A forced copy reads the entries it keeps from the host with the session lock released.
#[tokio::test]
async fn a_survivor_copy_reads_survivors_without_the_sessions_lock() {
    let rig = Rig::new().await;
    let journal = running_on_a_journal(&rig).await;
    journal.block();
    let rewrite = copy_after_the_first(&rig, &journal);
    let (free, ack) = while_the_harness_reads(&rig, &journal, rewrite, |_| {}).await;
    assert!(
        free,
        "the session's lock was held while the harness was read"
    );
    let ack = ack.unwrap_or_else(|refusal| panic!("the rewrite was refused: {refusal}"));
    let stored: Vec<_> = ack.assigned.iter().map(|a| a.mid.as_str()).collect();
    assert_eq!(stored, ["a2"]);
}

/// A survivor copy moves the session in one write with what it read, so one whose session
/// changed while the harness answered is refused as busy, with nothing written, and the
/// host hands the messages over again.
#[tokio::test]
async fn a_survivor_copy_that_finds_the_session_changed_is_refused_busy() {
    let rig = Rig::new().await;
    let journal = running_on_a_journal(&rig).await;
    let lineage = rig.runner.session(&rig.reference).unwrap().unwrap().lineage;
    journal.block();
    let rewrite = copy_after_the_first(&rig, &journal);
    let (_, ack) = while_the_harness_reads(&rig, &journal, rewrite, written_elsewhere).await;
    assert_eq!(ack.map(|_| ()), Err(crate::bridge::shim_v4::SESSION_BUSY));
    let session = rig.runner.session(&rig.reference).unwrap().unwrap();
    assert_eq!(
        session.lineage, lineage,
        "the session moved to another line"
    );
    let stored = rig
        .runner
        .store
        .snapshot(&rig.reference, |tx| tx.message_assignment("a2"))
        .unwrap();
    assert!(stored.is_none(), "the rewrite stored the new reply");
}

async fn numbered_history(name: &str, count: usize) -> Rig {
    let rig = Rig::named(name).await;
    let mut session = rig.runner.session(&rig.reference).unwrap().unwrap();
    session.head = false;
    rig.runner
        .store
        .write(&rig.reference, |tx| tx.put_session(&session, NOW))
        .unwrap();
    let rows: Vec<_> = (0..count)
        .map(|i| row(&format!("number-{i}"), "user", 1, None))
        .collect();
    rig.send(&rows).await;
    rig
}

fn leave_numbers(rig: &Rig, keep_end: u64) {
    rig.store.with_conn(|conn| {
        for (mid, ordinal) in [
            ("before-window", 0),
            ("before-cut", 2),
            ("from-cut-a", keep_end),
            ("from-cut-b", keep_end),
            ("beyond-end", keep_end + 9),
        ] {
            conn.execute("INSERT INTO harness_runner_message_index(session_ref,mid,ordinal,written_at) VALUES (?1,?2,?3,1)", rusqlite::params![rig.reference, mid, sql_i64(ordinal)?])?;
        }
        Ok(())
    }).unwrap();
}

fn assigned_number(rig: &Rig, mid: &str) -> Option<u64> {
    rig.runner
        .store
        .snapshot(&rig.reference, |tx| {
            Ok(tx.message_assignment(mid)?.map(|a| a.ordinal))
        })
        .unwrap()
}

fn cut_numbered_line(rig: &Rig, keep_end: u64) -> store::truncate::CutCost {
    let session = rig.runner.session(&rig.reference).unwrap().unwrap();
    let end = rig
        .runner
        .store
        .snapshot(&rig.reference, |tx| {
            Ok(tx.entry_catalog(&session.lineage)?.end)
        })
        .unwrap();
    store::truncate::take_cut_cost();
    let outcome = rig
        .runner
        .store
        .write(&rig.reference, |tx| {
            tx.cut_current_line(
                &store::truncate::LineCut {
                    lineage: session.lineage.clone(),
                    end,
                    keep_end,
                },
                NOW,
            )
        })
        .unwrap();
    assert!(matches!(outcome, store::truncate::CutOutcome::Cut(_)));
    store::truncate::take_cut_cost()
}

/// Lifetime message numbers from the cut on are forgotten even when no entry holds them,
/// including two messages assigned the same number. Historical shown part numbers stay.
#[tokio::test]
async fn a_cut_forgets_every_lifetime_number_from_its_end_but_keeps_shown_part_numbers() {
    let rig = numbered_history("cut-number-range", 5).await;
    leave_numbers(&rig, 4);
    crate::neutral::store::CompactionStore::open(rig.store.clone())
        .unwrap()
        .record_numbers(
            &rig.reference,
            NOW,
            &[
                (77, "number-4".into(), "0".into()),
                (78, "from-cut-a".into(), "0".into()),
            ],
        )
        .unwrap();
    let shown = session_rows(&rig)["runner_part_number"].clone();
    let before = rig.runner.session(&rig.reference).unwrap().unwrap();
    cut_numbered_line(&rig, 4);
    for mid in [
        "number-3",
        "number-4",
        "from-cut-a",
        "from-cut-b",
        "beyond-end",
    ] {
        assert_eq!(
            assigned_number(&rig, mid),
            None,
            "{mid} kept a number from the cut on"
        );
    }
    assert_eq!(assigned_number(&rig, "number-2"), Some(3));
    assert_eq!(session_rows(&rig)["runner_part_number"], shown);
    let after = rig.runner.session(&rig.reference).unwrap().unwrap();
    assert_eq!(after.lineage, before.lineage);
    assert_eq!(after.history_version, before.history_version + 1);
}

/// A cut does not scan its kept prefix, so an absent message's assignment there survives
/// while a copy sweeps it. The injected number violates the clean-window invariant
/// defined in `store::truncate`, which ordinary entry/index writes preserve.
#[tokio::test]
async fn a_cut_keeps_a_left_behind_number_before_it_while_a_copy_sweeps_it() {
    let cut = numbered_history("number-difference-cut", 5).await;
    let copy = numbered_history("number-difference-copy", 5).await;
    for rig in [&cut, &copy] {
        leave_numbers(rig, 4);
    }
    cut_numbered_line(&cut, 4);
    copy.runner
        .keep_surviving_prefix(&copy.reference, 3)
        .await
        .unwrap();
    assert_eq!(assigned_number(&cut, "before-cut"), Some(2));
    assert_eq!(assigned_number(&copy, "before-cut"), None);
    for rig in [&cut, &copy] {
        assert_eq!(assigned_number(rig, "before-window"), Some(0));
        for mid in ["from-cut-a", "from-cut-b", "beyond-end"] {
            assert_eq!(assigned_number(rig, mid), None);
        }
    }
}

#[tokio::test]
async fn forgetting_a_cuts_lifetime_numbers_costs_the_suffix_not_the_kept_prefix() {
    let mut costs = Vec::new();
    for count in [64, 4096] {
        let rig = numbered_history(&format!("number-cost-{count}"), count).await;
        let keep_end = count as u64 - 1;
        leave_numbers(&rig, keep_end);
        let cost = cut_numbered_line(&rig, keep_end);
        assert_eq!(assigned_number(&rig, "from-cut-a"), None);
        assert_eq!(assigned_number(&rig, "from-cut-b"), None);
        costs.push(cost);
    }
    assert_eq!(costs[0], costs[1], "the cut walked the kept prefix");
}

/// The host's listing after undo leaves out entries the runner wrote itself
/// (`RUNNER_ENTRY_KEY`). A cut keeps entries before the undo point exactly as the model
/// saw them, whoever wrote them, and removes one after it with the rest. The copy fallback
/// instead loses runner-written entries because it rebuilds from the host's own listing;
/// that is a known fallback limitation, not the intended prefix-preservation rule.
#[tokio::test]
async fn an_undo_keeps_runner_written_entries_before_the_cut_in_place() {
    struct Witness;
    #[async_trait::async_trait]
    impl crate::runner::lineage::UndoWitness for Witness {
        async fn holds(&self, mid: &str) -> Result<bool, String> {
            Ok(matches!(mid, "u1" | "u2"))
        }
        async fn listed_older(&self) -> Result<(Vec<String>, bool), String> {
            Ok((vec!["u1".into()], true))
        }
    }
    let rig = Rig::named("undo-runner-entry").await;
    let mut kept_runner = row("runner-kept", "user", 2, None);
    kept_runner[crate::runner::request_rides::RUNNER_ENTRY_KEY] = json!(true);
    let mut removed_runner = row("runner-removed", "user", 4, None);
    removed_runner[crate::runner::request_rides::RUNNER_ENTRY_KEY] = json!(true);
    rig.send(&[
        row("u1", "user", 1, None),
        kept_runner,
        row("u2", "user", 3, None),
        removed_runner,
        row("a2", "assistant", 5, Some("stop")),
    ])
    .await;
    let before = rig.runner.session(&rig.reference).unwrap().unwrap();
    let runner_entry = rig.entry("runner-kept");
    assert_eq!(runner_entry.ordinal, 2);
    assert_eq!(runner_entry.origin, "runner");
    let undone = rig
        .runner
        .undo_in_place(&rig.reference, Some("u2"), &Witness)
        .await
        .unwrap();
    assert_eq!(undone, crate::runner::lineage::Undo::Cut);
    let after = rig.runner.session(&rig.reference).unwrap().unwrap();
    assert_eq!(after.lineage, before.lineage);
    assert_eq!(after.history_version, before.history_version + 1);
    assert_eq!(rig.entry("runner-kept"), runner_entry);
    let line = rig
        .runner
        .store
        .snapshot(&rig.reference, |tx| tx.full_entry_index(&after.lineage))
        .unwrap();
    assert_eq!(
        line.entries
            .iter()
            .map(|entry| entry.mid.as_str())
            .collect::<Vec<_>>(),
        ["u1", "runner-kept", "u2"]
    );
    let page = rig
        .call("session.read", json!({"from_ordinal":1, "limit":10}))
        .await
        .unwrap();
    assert_eq!(page["messages"].as_array().unwrap().len(), 3, "{page}");
    assert_eq!(page["messages"][1]["mid"], "runner-kept");
}

/// The host keeps only `u1` and hands back reply `a2` as `renamed-a2`, without its user
/// turn `u2`. The reply stored again takes the run, write time and delivery of its removed
/// entry `a2`, not the run of the newest kept entry; its step is marked under both ids,
/// so session usage does not change. Its stored write time differs from its body's
/// timestamp, and its recorded delivery is absent from the body, so both need restoring.
#[tokio::test]
async fn a_prefix_rewrite_keeps_a_renamed_replys_run_and_counts_its_step_once() {
    let rig = Rig::named("prefix-alias").await;
    let mut answer = row("a2", "assistant", 4, Some("stop"));
    answer["message"]["usage"] = json!({"input":17, "output":3, "cacheRead":0, "cacheWrite":0});
    rig.send(&[
        row("u1", "user", 1, None),
        row("a1", "assistant", 2, Some("stop")),
        row("u2", "user", 3, None),
        answer.clone(),
    ])
    .await;
    assert_eq!(rig.entry("a2").written_at, TEN_O_CLOCK + 4_000);
    let stored_time = NOW + 123_456;
    assert_ne!(stored_time, TEN_O_CLOCK + 4_000);
    let delivery = json!({"mode": "idle_start"}).to_string();
    let updated = rig.store.with_conn(|conn| conn.execute(
        "UPDATE harness_runner_entry SET written_at=?3,delivered_as=?4 WHERE session_ref=?1 AND mid=?2",
        rusqlite::params![rig.reference, "a2", sql_i64(stored_time)?, delivery],
    )).unwrap();
    assert_eq!(updated, 1);
    let old = rig.entry("a2");
    assert_ne!(old.run_id, rig.entry("u1").run_id);
    assert!(old.run_id.is_some());
    assert_eq!(old.written_at, stored_time);
    assert_eq!(old.delivered_as.as_deref(), Some(delivery.as_str()));
    let usage = || {
        rig.runner
            .store
            .snapshot(&rig.reference, |tx| {
                Ok(serde_json::to_value(tx.session_usage()?).unwrap())
            })
            .unwrap()
    };
    let spent = usage();
    let before = rig.runner.session(&rig.reference).unwrap().unwrap();
    answer["id"] = json!("renamed-a2");
    rig.runner
        .replace_after_prefix(
            &rig.reference,
            1,
            Batch {
                historical: false,
                lineage: before.lineage.clone(),
                base: None,
                messages: vec![message(&answer)],
                steps: vec![],
                refusal: None,
            },
            std::collections::BTreeMap::from([("renamed-a2".into(), "a2".into())]),
            rig.runner.dispatch_mark(),
        )
        .await
        .unwrap();
    let restored = rig.entry("renamed-a2");
    assert_eq!(
        (restored.run_id, restored.written_at, restored.delivered_as),
        (old.run_id, stored_time, Some(delivery)),
        "the re-stored reply lost its removed entry's run, write time or delivery"
    );
    assert_eq!(usage(), spent, "the same model step was counted twice");
    let marked: u64 = rig.store.with_conn(|conn| conn.query_row(
        "SELECT COUNT(*) FROM harness_runner_usage_step WHERE session_ref=?1 AND mid IN ('a2','renamed-a2')",
        [&rig.reference], |r| read_u64(r, 0),
    )).unwrap();
    assert_eq!(marked, 2);
    assert_eq!(
        rig.runner.session(&rig.reference).unwrap().unwrap().lineage,
        before.lineage
    );
}

/// The stored bytes of every session-keyed table, not just rows exposed by history
/// reads. A failed rewrite must roll back metadata as well as transcript rows.
fn session_rows(rig: &Rig) -> std::collections::BTreeMap<String, Vec<Vec<String>>> {
    rig.store
        .with_conn(|conn| {
            let mut tables =
                conn.prepare("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")?;
            let tables = tables
                .query_map([], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let mut all = std::collections::BTreeMap::new();
            for table in tables {
                let session_key: bool = conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM pragma_table_info(?1) WHERE name='session_ref')",
                    [&table],
                    |r| r.get(0),
                )?;
                if !session_key {
                    continue;
                }
                let mut query =
                    conn.prepare(&format!("SELECT * FROM \"{table}\" WHERE session_ref=?1"))?;
                let columns = query.column_count();
                let mut rows = query
                    .query_map([&rig.reference], |row| {
                        (0..columns)
                            .map(|i| row.get_ref(i).map(|value| format!("{value:?}")))
                            .collect::<rusqlite::Result<Vec<_>>>()
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                rows.sort();
                all.insert(table, rows);
            }
            Ok(all)
        })
        .unwrap()
}

#[tokio::test]
async fn a_prefix_rewrite_cuts_a_long_line_without_reading_kept_bodies() {
    let rig = Rig::named("prefix-long").await;
    // Mark this session as not a person-driven head. Observing a head's person's run
    // can fetch that run's latest reply, a body read unrelated to the prefix rewrite.
    let mut idle = rig.runner.session(&rig.reference).unwrap().unwrap();
    idle.head = false;
    rig.runner
        .store
        .write(&rig.reference, |tx| tx.put_session(&idle, NOW))
        .unwrap();
    let journal = running_on_a_journal(&rig).await;
    let extra: Vec<_> = (0..4096)
        .map(|i| row(&format!("long-{i}"), "user", 4, None))
        .collect();
    journal.rows.lock().unwrap().extend(
        extra
            .iter()
            .map(|r| (r["id"].as_str().unwrap().into(), r.clone())),
    );
    rig.send(&extra).await;
    rig.runner.forget_cached_bodies(&rig.reference);
    rig.runner
        .store
        .install_test_reader(&rig.reference, journal.clone());
    let before = rig.runner.session(&rig.reference).unwrap().unwrap();
    let entries = rig
        .runner
        .store
        .snapshot(&rig.reference, |tx| {
            Ok(tx.full_entry_index(&before.lineage)?.entries)
        })
        .unwrap();
    let kept = entries.len() - 2;
    let rows_before = session_rows(&rig)["harness_runner_entry"].clone();
    let reads = journal.reads.load(std::sync::atomic::Ordering::SeqCst);
    let appended = row("replacement", "user", 5, None);
    let ack = rig
        .runner
        .replace_after_prefix(
            &rig.reference,
            kept,
            Batch {
                historical: false,
                lineage: before.lineage.clone(),
                base: None,
                messages: vec![message(&appended)],
                steps: vec![],
                refusal: None,
            },
            Default::default(),
            rig.runner.dispatch_mark(),
        )
        .await
        .unwrap();
    let after = rig.runner.session(&rig.reference).unwrap().unwrap();
    assert_eq!(after.lineage, before.lineage);
    assert_eq!(after.history_version, before.history_version + 1);
    assert_eq!(
        journal.reads.load(std::sync::atomic::Ordering::SeqCst),
        reads,
        "a prefix rewrite read host bodies"
    );
    let rows_after = session_rows(&rig)["harness_runner_entry"].clone();
    for entry in &entries[..kept] {
        let marker = format!(
            "{:?}",
            rusqlite::types::ValueRef::Text(entry.mid.as_bytes())
        );
        let old = rows_before
            .iter()
            .find(|row| row.contains(&marker))
            .unwrap();
        let new = rows_after.iter().find(|row| row.contains(&marker)).unwrap();
        assert_eq!(new, old, "kept entry {} changed", entry.mid);
    }
    let keep_end = entries[kept].ordinal;
    assert_eq!(ack.assigned.len(), 1);
    assert_eq!(ack.assigned[0].ordinal, keep_end);
    assert_eq!(
        rig.entry("replacement").host_semantic_digest,
        store::entry_codec::for_session(&before)
            .unwrap()
            .decode(&appended)
            .semantic_digest
    );
    let current = rig
        .runner
        .store
        .snapshot(&rig.reference, |tx| {
            Ok(tx.full_entry_index(&after.lineage)?.entries)
        })
        .unwrap();
    assert_eq!(current.len(), kept + 1);
    assert_eq!(current.last().unwrap().mid, "replacement");
    assert!(rig
        .runner
        .store
        .snapshot(&rig.reference, |tx| tx.history_kept_through(
            before.history_version,
            after.history_version,
            keep_end - 1
        ))
        .unwrap());
}

#[tokio::test]
async fn a_prefix_rewrite_failure_after_intake_rolls_back_the_whole_session() {
    // It interrupts a rewrite through the runner test seam that waits for this switch.
    thalamus_harness_runner::test_seams::switch_on();
    use crate::runner::lineage::{RewriteStep, INTERRUPT_REWRITE};
    let rig = Rig::named("prefix-rollback").await;
    let _journal = running_on_a_journal(&rig).await;
    let before = session_rows(&rig);
    let session = rig.runner.session(&rig.reference).unwrap().unwrap();
    INTERRUPT_REWRITE
        .lock()
        .unwrap()
        .insert((rig.reference.clone(), RewriteStep::Stored));
    let result = rig
        .runner
        .replace_after_prefix(
            &rig.reference,
            1,
            Batch {
                historical: false,
                lineage: session.lineage,
                base: None,
                messages: vec![message(&row("a2", "assistant", 4, Some("stop")))],
                steps: vec![],
                refusal: None,
            },
            Default::default(),
            rig.runner.dispatch_mark(),
        )
        .await;
    INTERRUPT_REWRITE
        .lock()
        .unwrap()
        .remove(&(rig.reference.clone(), RewriteStep::Stored));
    assert_eq!(result.map(|_| ()), Err("rewrite_interrupted"));
    assert_eq!(
        session_rows(&rig),
        before,
        "the failed write changed the session"
    );
}

/// Pi's run.status exposes the classification read from its pinned pi-ai error envelope.
#[tokio::test]
async fn a_pi_run_status_carries_the_classified_provider_error() {
    let rig = Rig::named("pi-classified-provider-error").await;
    let mut failed = row("pi-rate-limit", "assistant", 2, Some("error"));
    failed["message"]["errorMessage"] =
        json!(r#"429: {"type":"error","error":{"type":"rate_limit_error","message":"slow down"}}"#);
    rig.send(&[row("pi-error-prompt", "user", 1, None), failed.clone()])
        .await;
    let lineage = rig.runner.session(&rig.reference).unwrap().unwrap().lineage;
    let run_id = "pi-classified-provider-error";
    let raw = serde_json::value::RawValue::from_string(failed.to_string()).unwrap();
    let rows = crate::runner::read::parse_rows(vec![raw]);
    let (state, error) =
        crate::runner::read::outcome(&rows.iter().collect::<Vec<_>>(), false, None).unwrap();
    assert_eq!(state, "error");
    rig.runner
        .store
        .write(&rig.reference, |tx| {
            let run: RunRecord = serde_json::from_value(json!({
                "run_id":run_id,"lineage":lineage,"send_id":"","state":"active",
                "start_message":"pi-error-prompt"
            }))
            .unwrap();
            tx.put_run_state(run_id, &run)?;
            tx.bind_mid_owner("pi-error-prompt", run_id, None)?;
            tx.bind_mid_owner("pi-rate-limit", run_id, None)
        })
        .unwrap();
    rig.runner
        .store
        .write(&rig.reference, |tx| {
            let mut run: RunRecord = tx.run_state(run_id)?.unwrap();
            run.state = "error".into();
            run.error = Some(serde_json::to_value(error).unwrap());
            run.ended_at = Some(TEN_O_CLOCK + 3_000);
            tx.put_run_state(run_id, &run)
        })
        .unwrap();
    let status = rig
        .call("run.status", json!({"run_id":run_id}))
        .await
        .unwrap();
    assert_eq!(status["state"], "error");
    assert_eq!(status["error"]["class"], "transient");
    assert_eq!(
        status["error"]["provider_code"],
        cortexkit_role_llm_runner::errors::provider_codes::PROVIDER_ERROR
    );
    assert!(cortexkit_role_llm_runner::errors::provider_codes::CODES
        .contains(&status["error"]["provider_code"].as_str().unwrap()));
    assert_eq!(status["error"]["status"], 429);
    assert_eq!(status["error"]["provider_detail_code"], "rate_limit_error");
    crate::runner::tests::record_host_parity_sample("pi-run-status-provider-error.json", &status);
}
