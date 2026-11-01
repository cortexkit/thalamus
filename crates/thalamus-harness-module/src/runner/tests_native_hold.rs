use super::*;

const ASSISTANT: &str = "msg_16d79893d001ZG0PAZqoi22J5u";
const TEXT: &str = "prt_16d7992be001iVMnh8vhmM07Yq";
const TOOL: &str = "prt_16d7992c3001l5PnhLR70SgZTx";

async fn held_native_steer(release: &str) {
    let h = compaction_tests::hosted();
    let mut opening = send("cf-held-prompt-5", "opening");
    opening["plan"] = compaction_tests::rendering_plan();
    h.f.call(&owner(), "session.send", opening).await.unwrap();
    let key = owner().session_ref().unwrap();
    let parent: Value =
        h.f.host
            .session(|session| serde_json::from_str(&session.rows[0]).unwrap());
    let mut assistant = json!({"info":{"id":ASSISTANT,"role":"assistant","parentID":parent["info"]["id"],"time":{"created":parent["info"]["time"]["created"]}},"parts":[
        {"id":"start","type":"step-start"},
        {"id":TEXT,"type":"text","text":"cf-held-step-1"},
        {"id":TOOL,"type":"tool","tool":"read","callID":"held","state":{"status":"running","input":{}}}]});
    h.f.host.push_raw(&assistant.to_string());
    // The native lifecycle stream announces the unfinished assistant before the
    // later user write; neither message has a transcript ordinal yet.
    h.f.runner
        .store
        .write(&key, |tx| {
            crate::runner::subscribe::record_message(tx, &assistant, false)
        })
        .unwrap();
    let mut native = send("cf-held-steer-7", "native-steer");
    native["delivery"] = json!("steer");
    let reply = h.f.call(&owner(), "session.send", native).await.unwrap();
    let steer = h.f.host.session(|session| {
        serde_json::from_str::<Value>(session.rows.last().unwrap()).unwrap()["info"]["id"]
            .as_str()
            .unwrap()
            .to_owned()
    });
    assert!(
        reply.get("delivered").is_some(),
        "native receipt must not wait for an ordinal: {reply}"
    );
    let status =
        h.f.call(&owner(), "send.status", json!({"send_id":"native-steer"}))
            .await
            .unwrap();
    assert_eq!(status, reply);
    h.f.runner
        .store
        .snapshot(&key, |tx| {
            assert!(
                tx.mid_owner(&steer)?.is_some(),
                "owner evidence is immediate"
            );
            assert!(tx.message_assignment(ASSISTANT)?.is_none());
            assert!(
                tx.message_assignment(&steer)?.is_none(),
                "a receipt assigned the steer ahead of its unfinished predecessor"
            );
            Ok(())
        })
        .unwrap();
    {
        use crate::bridge::shim_v4::{Batch, Message, Step, WindowIngest};
        let user = h.f.host.session(|session| {
            serde_json::from_str::<Value>(session.rows.last().unwrap()).unwrap()
        });
        let session = h.f.runner.session(&key).unwrap().unwrap();
        let ack =
            h.f.runner
                .batch(
                    &key,
                    Batch {
                        lineage: session.lineage.clone(),
                        base: None,
                        messages: vec![Message {
                            mid: steer.clone(),
                            digest: store::transcript::digest(&user),
                            model_digest: None,
                            edit: None,
                            message: user.clone(),
                            live: false,
                            point_read: false,
                            tag_rendered: Some(true),
                            tags: vec![],
                        }],
                        steps: vec![Step {
                            live: Some(assistant.clone()),
                            ..Default::default()
                        }],
                        refusal: None,
                        resync: None,
                    },
                )
                .await
                .unwrap();
        assert!(
            ack.staged,
            "batch ingest bypassed the unfinished-prefix hold"
        );
        assert!(ack.assigned.is_empty());
        let rejected =
            h.f.runner
                .batch(
                    &key,
                    Batch {
                        lineage: session.lineage,
                        base: None,
                        messages: vec![],
                        steps: vec![],
                        refusal: None,
                        resync: Some(
                            json!({"reason":"unfinished-prefix-probe","messages":[parent,user]}),
                        ),
                    },
                )
                .await;
        assert!(
            rejected.is_err(),
            "snapshot replacement assigned a later native row across the hold"
        );
        assert!(h
            .f
            .runner
            .store
            .snapshot(&key, |tx| tx.message_assignment(&steer))
            .unwrap()
            .is_none());
    }
    let model_calls = h.f.host.session(|session| session.model_requests);
    let host = h.f.host.only();
    {
        let mut sessions = h.f.host.sessions.lock().unwrap();
        let session = sessions.get_mut(&host).unwrap();
        if release == "removed" {
            session.rows.retain(|raw| {
                serde_json::from_str::<Value>(raw).unwrap()["info"]["id"] != ASSISTANT
            });
        } else {
            if release == "aborted" {
                assistant["info"]["error"] =
                    json!({"name":"MessageAbortedError","data":{"message":"aborted"}});
                assistant["parts"][2]["state"] =
                    json!({"status":"error","input":{},"error":"aborted"});
            } else {
                assistant["info"]["time"]["completed"] = json!(7);
                assistant["info"]["finish"] = json!(if release == "ended" {
                    "stop"
                } else {
                    "tool-calls"
                });
                assistant["parts"][2]["state"] = json!({"status":"completed","input":{},"output":"{\"marker\":\"cf-call-3-result\"}"});
            }
            let at = session
                .rows
                .iter()
                .position(|raw| {
                    serde_json::from_str::<Value>(raw).unwrap()["info"]["id"] == ASSISTANT
                })
                .unwrap();
            session.rows[at] = assistant.to_string();
        }
        if release != "finished" {
            session.busy = false;
        }
    }
    // No next SDK/model turn supplies an array: the pending native window must
    // drain from exact-ID reads when the predecessor closes or disappears.
    h.f.runner.observe(&key).await;
    h.f.runner
        .store
        .snapshot(&key, |tx| {
            let expected = if release == "removed" { 1 } else { 2 };
            assert_eq!(tx.message_assignment(&steer)?.unwrap().ordinal, expected);
            if release == "removed" {
                assert!(tx.message_assignment(ASSISTANT)?.is_none());
            } else {
                assert_eq!(tx.message_assignment(ASSISTANT)?.unwrap().ordinal, 1);
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(
        h.f.host.session(|session| session.model_requests),
        model_calls,
        "releasing the ordinal hold started another model turn"
    );
    let after =
        h.f.call(&owner(), "send.status", json!({"send_id":"native-steer"}))
            .await
            .unwrap();
    assert_eq!(after["delivered"], reply["delivered"]);
    assert_eq!(
        h.f.host
            .history_reads
            .load(std::sync::atomic::Ordering::SeqCst),
        0
    );
    if release == "finished" {
        let page = h.read().await;
        let entry = |mid: &str| {
            page["messages"]
                .as_array()
                .unwrap()
                .iter()
                .find(|entry| entry["mid"] == mid)
                .unwrap()
        };
        let tag = |mid: &str, part: &str| {
            entry(mid)["tags"]
                .as_array()
                .unwrap()
                .iter()
                .find(|tag| tag["part"] == part)
                .unwrap()["tag"]
                .as_str()
                .unwrap()
        };
        // These are the model's literal numbers for the captured native order:
        // prompt, assistant text and tool, then the later native steer.
        assert_eq!(tag(ASSISTANT, "1"), "§2§");
        assert_eq!(tag(ASSISTANT, "2"), "§3§");
        assert_eq!(tag(&steer, "0"), "§4§");
        assert_eq!(entry(ASSISTANT)["message"]["parts"][1]["id"], TEXT);
    }
}

/// The plugin forwards OpenCode's events for a message: its info, then each part as
/// it changes.
async fn forward_events(h: &compaction_tests::Hosted, key: &str, message: &Value) {
    let mut batch = vec![json!({"type":"message.updated","properties":{"info":message["info"]}})];
    for part in message["parts"].as_array().unwrap() {
        let mut part = part.clone();
        part["messageID"] = message["info"]["id"].clone();
        batch.push(json!({"type":"message.part.updated","properties":{"part":part}}));
    }
    h.f.runner
        .ingest_events(
            key,
            crate::bridge::shim_v4::EventBatch { batch, gap: false },
        )
        .await
        .unwrap();
}

/// The held call and steer as the plugin reports them when the module learns of the
/// unfinished assistant only from OpenCode's forwarded events. No model step runs
/// while the call is held: the plugin's window batch for the announced steer carries
/// the live assistant beside it, and after the assistant finishes a later window
/// batch supplies it as a point read.
/// The plugin lists event-queued messages in OpenCode's order (creation time, then
/// id), so a replay of both lists the assistant first. The read must then give each
/// part the number the next model step shows it.
#[tokio::test]
async fn held_steer_from_event_batches_numbers_parts_in_the_order_the_model_sees() {
    use crate::bridge::shim_v4::{Batch, Message, WindowIngest};
    let h = compaction_tests::hosted();
    let mut opening = send("cf-held-prompt-5", "opening");
    opening["plan"] = compaction_tests::rendering_plan();
    h.f.call(&owner(), "session.send", opening).await.unwrap();
    let key = owner().session_ref().unwrap();
    let parent: Value =
        h.f.host
            .session(|session| serde_json::from_str(&session.rows[0]).unwrap());
    let mut assistant = json!({"info":{"id":ASSISTANT,"role":"assistant","parentID":parent["info"]["id"],"time":{"created":parent["info"]["time"]["created"]}},"parts":[
        {"id":"start","type":"step-start"},
        {"id":TEXT,"type":"text","text":"cf-held-step-1"},
        {"id":TOOL,"type":"tool","tool":"read","callID":"held","state":{"status":"running","input":{}}}]});
    h.f.host.push_raw(&assistant.to_string());
    forward_events(&h, &key, &assistant).await;
    // The tool call is held. The steer is sent, and the host stores it after the
    // unfinished assistant.
    let mut native = send("cf-held-steer-7", "native-steer");
    native["delivery"] = json!("steer");
    h.f.call(&owner(), "session.send", native).await.unwrap();
    let user = h
        .f
        .host
        .session(|session| serde_json::from_str::<Value>(session.rows.last().unwrap()).unwrap());
    let steer = user["info"]["id"].as_str().unwrap().to_owned();
    forward_events(&h, &key, &user).await;
    let lineage = h.f.runner.session(&key).unwrap().unwrap().lineage;
    let message = |value: &Value, live: bool, point_read: bool| Message {
        mid: value["info"]["id"].as_str().unwrap().to_owned(),
        digest: store::transcript::digest(value),
        model_digest: None,
        edit: None,
        message: value.clone(),
        live,
        point_read,
        tag_rendered: Some(true),
        tags: vec![],
    };
    let batch = |messages: Vec<Message>| Batch {
        lineage: lineage.clone(),
        base: None,
        messages,
        steps: vec![],
        refusal: None,
        resync: None,
    };
    // The plugin's window batch for the announced steer carries the live assistant.
    let live = json!({"info":assistant["info"],"parts":[assistant["parts"][2]]});
    let ack =
        h.f.runner
            .batch(
                &key,
                batch(vec![
                    message(&user, false, false),
                    message(&live, true, false),
                ]),
            )
            .await
            .unwrap();
    assert!(ack.staged && ack.assigned.is_empty());
    h.f.runner.observe(&key).await;
    // The call is released and the assistant finishes asking for its next step.
    assistant["info"]["time"]["completed"] = json!(7);
    assistant["info"]["finish"] = json!("tool-calls");
    assistant["parts"][2]["state"] =
        json!({"status":"completed","input":{},"output":"{\"marker\":\"cf-call-3-result\"}"});
    {
        let host = h.f.host.only();
        let mut sessions = h.f.host.sessions.lock().unwrap();
        let session = sessions.get_mut(&host).unwrap();
        let at = session
            .rows
            .iter()
            .position(|raw| serde_json::from_str::<Value>(raw).unwrap()["info"]["id"] == ASSISTANT)
            .unwrap();
        session.rows[at] = assistant.to_string();
    }
    forward_events(&h, &key, &assistant).await;
    // A replay of the plugin's event-queued messages: the finished assistant as a
    // point read, then the steer still waiting for its ordinal.
    let point = json!({"info":assistant["info"],"parts":[]});
    h.f.runner
        .batch(
            &key,
            batch(vec![
                message(&point, false, true),
                message(&user, false, false),
            ]),
        )
        .await
        .unwrap();
    h.f.runner.observe(&key).await;
    // The next model step's window carries both again, in OpenCode's order.
    h.f.runner
        .batch(
            &key,
            batch(vec![
                message(&assistant, false, false),
                message(&user, false, false),
            ]),
        )
        .await
        .unwrap();
    let (assistant_at, steer_at) =
        h.f.runner
            .store
            .snapshot(&key, |tx| {
                Ok((
                    tx.message_assignment(ASSISTANT)?.map(|a| a.ordinal),
                    tx.message_assignment(&steer)?.map(|a| a.ordinal),
                ))
            })
            .unwrap();
    assert!(
        assistant_at.is_some() && assistant_at < steer_at,
        "the steer took a position ahead of the assistant before it: assistant {assistant_at:?}, steer {steer_at:?}"
    );
    let page = h.read().await;
    let tag = |mid: &str, part: &str| {
        page["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["mid"] == mid)
            .unwrap()["tags"]
            .as_array()
            .unwrap()
            .iter()
            .find(|tag| tag["part"] == part)
            .unwrap()["tag"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    // The model's numbers for OpenCode's order: prompt, the step's text and its
    // tool result, then the steer.
    assert_eq!(tag(ASSISTANT, "1"), "§2§");
    assert_eq!(tag(ASSISTANT, "2"), "§3§");
    assert_eq!(tag(&steer, "0"), "§4§");
}

/// A steer that lands while a step is still running (its tool call executing, not held)
/// is stored after the unfinished assistant, as OpenCode orders them, even when the
/// plugin's batch for the steer carries only the steer and the last event before it was
/// an update of the running call: an update of one part says nothing about whether its
/// message finished, so it must not lift the assistant's fence.
#[tokio::test]
async fn a_steer_during_a_running_step_waits_for_the_assistant_before_it() {
    use crate::bridge::shim_v4::{Batch, Message, WindowIngest};
    let h = compaction_tests::hosted();
    let mut opening = send("cf-running-prompt-5", "opening");
    opening["plan"] = compaction_tests::rendering_plan();
    h.f.call(&owner(), "session.send", opening).await.unwrap();
    let key = owner().session_ref().unwrap();
    let parent: Value =
        h.f.host
            .session(|session| serde_json::from_str(&session.rows[0]).unwrap());
    let mut assistant = json!({"info":{"id":ASSISTANT,"role":"assistant","parentID":parent["info"]["id"],"time":{"created":parent["info"]["time"]["created"]}},"parts":[
        {"id":"start","type":"step-start"},
        {"id":TEXT,"type":"text","text":"cf-running-step-1"},
        {"id":TOOL,"type":"tool","tool":"read","callID":"running","state":{"status":"running","input":{}}}]});
    h.f.host.push_raw(&assistant.to_string());
    forward_events(&h, &key, &assistant).await;
    let mut native = send("cf-running-steer-7", "native-steer");
    native["delivery"] = json!("steer");
    h.f.call(&owner(), "session.send", native).await.unwrap();
    let user = h
        .f
        .host
        .session(|session| serde_json::from_str::<Value>(session.rows.last().unwrap()).unwrap());
    let steer = user["info"]["id"].as_str().unwrap().to_owned();
    forward_events(&h, &key, &user).await;
    let lineage = h.f.runner.session(&key).unwrap().unwrap().lineage;
    let message = |value: &Value| Message {
        mid: value["info"]["id"].as_str().unwrap().to_owned(),
        digest: store::transcript::digest(value),
        model_digest: None,
        edit: None,
        message: value.clone(),
        live: false,
        point_read: false,
        tag_rendered: Some(true),
        tags: vec![],
    };
    let batch = |messages: Vec<Message>| Batch {
        lineage: lineage.clone(),
        base: None,
        messages,
        steps: vec![],
        refusal: None,
        resync: None,
    };
    // OpenCode keeps reporting the running call (its title and metadata change while
    // it runs), so a running tool part's update can be the last event before the steer.
    let mut running = assistant["parts"][2].clone();
    running["messageID"] = assistant["info"]["id"].clone();
    running["state"]["title"] = json!("reading");
    h.f.runner
        .ingest_events(
            &key,
            crate::bridge::shim_v4::EventBatch {
                batch: vec![json!({"type":"message.part.updated","properties":{"part":running}})],
                gap: false,
            },
        )
        .await
        .unwrap();
    // The plugin reports the finished steer on its own: the assistant is still running.
    let ack =
        h.f.runner
            .batch(&key, batch(vec![message(&user)]))
            .await
            .unwrap();
    assert!(
        ack.assigned.is_empty(),
        "the steer took an ordinal while the assistant before it was still running: {:?}",
        ack.assigned
    );
    // The step finishes; the next batch carries both in OpenCode's order.
    assistant["info"]["time"]["completed"] = json!(7);
    assistant["info"]["finish"] = json!("tool-calls");
    assistant["parts"][2]["state"] =
        json!({"status":"completed","input":{},"output":"cf-running-result"});
    {
        let host = h.f.host.only();
        let mut sessions = h.f.host.sessions.lock().unwrap();
        let session = sessions.get_mut(&host).unwrap();
        let at = session
            .rows
            .iter()
            .position(|raw| serde_json::from_str::<Value>(raw).unwrap()["info"]["id"] == ASSISTANT)
            .unwrap();
        session.rows[at] = assistant.to_string();
    }
    forward_events(&h, &key, &assistant).await;
    h.f.runner
        .batch(&key, batch(vec![message(&assistant), message(&user)]))
        .await
        .unwrap();
    let (assistant_at, steer_at) =
        h.f.runner
            .store
            .snapshot(&key, |tx| {
                Ok((
                    tx.message_assignment(ASSISTANT)?.map(|a| a.ordinal),
                    tx.message_assignment(&steer)?.map(|a| a.ordinal),
                ))
            })
            .unwrap();
    assert!(
        assistant_at.is_some() && assistant_at < steer_at,
        "the steer took a position ahead of the assistant before it: assistant {assistant_at:?}, steer {steer_at:?}"
    );
}

#[tokio::test]
async fn native_steer_tag_numbers_match_the_captured_model_order() {
    held_native_steer("finished").await;
}
#[tokio::test]
async fn native_steer_releases_after_abort() {
    held_native_steer("aborted").await;
}
#[tokio::test]
async fn native_steer_releases_after_removal() {
    held_native_steer("removed").await;
}
#[tokio::test]
async fn native_steer_releases_when_run_ends_without_another_turn() {
    held_native_steer("ended").await;
}

/// A step whose loop died before the model call leaves its assistant message stored with
/// no parts and no completion time. While the host is busy it stays pending; once the
/// host is idle it is retired, so the session can park and later messages are numbered.
#[tokio::test]
async fn an_assistant_message_a_dead_step_left_unfinished_is_retired_once_the_host_is_idle() {
    const ORPHAN: &str = "msg_16d79893d001ZG0PAZqoi99Zz9";
    let h = compaction_tests::hosted();
    let mut opening = send("orphan-prompt", "orphan-opening");
    opening["plan"] = compaction_tests::rendering_plan();
    h.f.call(&owner(), "session.send", opening).await.unwrap();
    let key = owner().session_ref().unwrap();
    let parent: Value =
        h.f.host
            .session(|session| serde_json::from_str(&session.rows[0]).unwrap());
    let orphan = json!({"info":{"id":ORPHAN,"role":"assistant","parentID":parent["info"]["id"],"time":{"created":parent["info"]["time"]["created"]}},"parts":[]});
    h.f.host.push_raw(&orphan.to_string());
    h.f.runner
        .store
        .write(&key, |tx| {
            crate::runner::subscribe::record_message(tx, &orphan, false)
        })
        .unwrap();
    let pending = || {
        h.f.runner
            .store
            .snapshot(&key, |tx| {
                Ok(tx.transport()?.1["native_pending"][ORPHAN].is_object())
            })
            .unwrap()
    };
    assert!(pending(), "the dead step's message is held as pending");
    // Busy: a live step's message may still be filled in.
    h.f.runner.observe(&key).await;
    assert!(pending(), "retired while the host was busy");
    // Idle: no loop can finish it any more.
    h.f.host.answer(&h.f.host.only(), "done", None);
    h.f.runner.observe(&key).await;
    assert!(!pending(), "still pending once the host was idle");
    assert!(h
        .f
        .runner
        .store
        .snapshot(&key, |tx| tx.source_retired(ORPHAN))
        .unwrap());
}

/// A run whose loop died (its last real step called a local tool, then the next step died
/// before the model call) gets no further step once the host is idle. Retiring that dead
/// step ends the run straight away, as the idle backstop would after its wait, so a send
/// queued behind it is not held for minutes.
#[tokio::test]
async fn a_run_whose_next_step_died_ends_once_the_dead_step_is_retired() {
    const ORPHAN: &str = "msg_16d79893d001ZG0PAZqoi99Zz9";
    let h = compaction_tests::hosted();
    let mut opening = send("dead-loop-prompt", "dead-loop-opening");
    opening["plan"] = compaction_tests::rendering_plan();
    let run = h.f.call(&owner(), "session.send", opening).await.unwrap()["run_id"].clone();
    let key = owner().session_ref().unwrap();
    let parent: Value =
        h.f.host
            .session(|session| serde_json::from_str(&session.rows[0]).unwrap());
    let created = parent["info"]["time"]["created"].as_u64().unwrap_or(1);
    // The run's last real step called a local tool: OpenCode would step again.
    let tool_step = json!({"info":{"id":"msg_16d79893c001ToolStepAAAAAA","role":"assistant","parentID":parent["info"]["id"],
        "finish":"tool-calls","time":{"created":created + 1,"completed":created + 2}},
        "parts":[{"id":"prt_tool","type":"tool","callID":"call_local","tool":"read",
            "state":{"status":"completed","input":{"filePath":"/x"},"output":"ok"}}]});
    h.f.host.push_raw(&tool_step.to_string());
    // That next step died before the model call.
    let orphan = json!({"info":{"id":ORPHAN,"role":"assistant","parentID":parent["info"]["id"],"time":{"created":created + 3}},"parts":[]});
    h.f.host.push_raw(&orphan.to_string());
    h.f.runner
        .store
        .write(&key, |tx| {
            crate::runner::subscribe::record_message(tx, &orphan, false)
        })
        .unwrap();
    for session in h.f.host.sessions.lock().unwrap().values_mut() {
        session.busy = false;
    }
    h.f.runner.observe(&key).await;
    let status =
        h.f.call(&owner(), "run.status", json!({"run_id": run}))
            .await
            .unwrap();
    assert_eq!(status["state"], "interrupted", "{status}");
}
