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
