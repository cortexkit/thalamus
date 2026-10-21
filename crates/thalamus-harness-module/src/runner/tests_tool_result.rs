//! The `tool_result` delivery mode (contract §9.7) on OpenCode 1: a send held while a
//! tool call runs goes out appended to that call's result at the next model step, and
//! every later step replays the same bytes, across a module restart too. With no tool
//! result coming it falls through to the list's next mode.
use super::compaction_tests::{hosted, Hosted};
use super::*;
use crate::bridge::shim::{Edit, Field};
use crate::compaction::service::StepOutcome;

fn ordered(id: &str, modes: Value) -> Value {
    json!({"send_id": id, "prompt": format!("reminder {id}"), "delivery": modes})
}

/// The host id of the only session's first row: the user message that started the run.
fn first_user(h: &Hosted) -> Value {
    h.f.host
        .session(|s| serde_json::from_str::<Value>(&s.rows[0]).unwrap()["info"]["id"].clone())
}

/// One tool part, as OpenCode stores it: its result text once completed.
fn tool(call: &str, status: &str) -> Value {
    let mut state = json!({"status": status, "input": {"call": call}});
    if status == "completed" {
        state["output"] = json!(format!("result of {call}"));
    }
    json!({"id": format!("p-{call}"), "type": "tool", "callID": call, "tool": "read", "state": state})
}

/// An assistant step holding one tool call: still running while the host writes it,
/// or finished asking for that call's result.
fn tool_step(id: &str, parent: &Value, call: &str, finished: bool) -> Value {
    if finished {
        json!({"info": {"id": id, "role": "assistant", "parentID": parent, "finish": "tool-calls", "time": {"created": 5, "completed": 6}},
               "parts": [{"id": format!("{id}-text"), "type": "text", "text": "checking"}, tool(call, "completed")]})
    } else {
        json!({"info": {"id": id, "role": "assistant", "parentID": parent, "time": {"created": 5}},
               "parts": [{"id": format!("{id}-text"), "type": "text", "text": "checking"}, tool(call, "running")]})
    }
}

/// The assistant message OpenCode creates for the next step before it builds that
/// step's request: no parts yet, not finished.
fn next_step(id: &str, parent: &Value) -> Value {
    json!({"info": {"id": id, "role": "assistant", "parentID": parent, "time": {"created": 7}}, "parts": []})
}

fn set_row(h: &Hosted, index: usize, row: &Value) {
    let id = h.f.host.only();
    h.f.host.sessions.lock().unwrap().get_mut(&id).unwrap().rows[index] = row.to_string();
}

/// The append edits a sent step makes to tool results' output.
fn appends(outcome: &StepOutcome) -> Vec<Edit> {
    let StepOutcome::Send(rendered) = outcome else {
        panic!("the step was not sent: {outcome:?}");
    };
    rendered
        .edits
        .iter()
        .filter(|e| {
            matches!(
                e,
                Edit::Append {
                    field: Field::Output,
                    ..
                }
            )
        })
        .cloned()
        .collect()
}

/// The page entry holding a send's text.
fn holding(page: &Value, text: &str) -> Vec<Value> {
    page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|m| {
            m["message"]["parts"]
                .as_array()
                .is_some_and(|parts| parts.iter().any(|p| p["text"] == text))
        })
        .cloned()
        .collect()
}

#[tokio::test]
async fn a_tool_result_send_rides_the_first_tool_result_and_replays_byte_identical() {
    let mut h = hosted();
    let first =
        h.f.call(&owner(), "session.send", send("hello", "first"))
            .await
            .unwrap();
    let parent = first_user(&h);
    // The model asked for a tool, which is still running.
    h.f.host
        .push_raw(&tool_step("a1", &parent, "c1", false).to_string());
    let rides = ordered("rides", json!(["tool_result", "steer", "idle_start"]));
    let reply =
        h.f.call(&owner(), "session.send", rides.clone())
            .await
            .unwrap();
    // Steer is possible here too, but the list puts tool_result first: the send waits
    // for the step that sends the call's result, and nothing reaches the host.
    assert_eq!(reply["state"], "pending", "{reply}");
    assert!(reply.get("delivered").is_none(), "{reply}");
    assert_eq!(h.f.host.session(|s| s.rows.len()), 2);

    // The call finishes and OpenCode builds the next step's request.
    set_row(&h, 1, &tool_step("a1", &parent, "c1", true));
    h.f.host.push_raw(&next_step("a2", &parent).to_string());
    let landed = appends(&h.step().await);
    let expected = vec![Edit::Append {
        mid: "a1".into(),
        part: 1,
        text: "\n\nreminder rides".into(),
        field: Field::Output,
    }];
    assert_eq!(landed, expected);
    // OpenCode's stored tool result is never changed.
    let stored: Value =
        h.f.host
            .session(|s| serde_json::from_str(&s.rows[1]).unwrap());
    assert_eq!(stored["parts"][1]["state"]["output"], "result of c1");

    let reply =
        h.f.call(&owner(), "session.send", rides.clone())
            .await
            .unwrap();
    assert_eq!(reply["run_id"], first["run_id"], "{reply}");
    assert_eq!(reply["delivered"], json!({"as": "step", "ref": "p-c1"}));
    let page = h.read().await;
    let entry = match holding(&page, "reminder rides").as_slice() {
        [entry] => entry.clone(),
        other => panic!("expected one entry holding the send: {other:?}"),
    };
    assert_eq!(
        entry["delivered_as"],
        json!({"mode": "tool_result", "call_key": "p-c1"})
    );
    assert_eq!(entry["role"], "user");
    // Right after the step whose tool result carried it.
    assert_eq!(page["messages"][1]["mid"], "a1");
    assert_eq!(entry["ordinal"], 2);

    // A module restart changes nothing: the record, not a new render, decides the bytes.
    h.restart();
    assert_eq!(appends(&h.step().await), expected);
    assert_eq!(
        h.f.call(&owner(), "session.send", rides.clone())
            .await
            .unwrap(),
        reply
    );
    assert_eq!(
        holding(&h.read().await, "reminder rides"),
        vec![entry.clone()]
    );

    // The next step asks for another tool. Its result carries nothing; the earlier
    // result is replayed exactly as it was first sent.
    set_row(&h, 2, &tool_step("a2", &parent, "c2", true));
    h.f.host.push_raw(&next_step("a3", &parent).to_string());
    assert_eq!(appends(&h.step().await), expected);
    assert_eq!(appends(&h.step().await), expected);
    assert_eq!(holding(&h.read().await, "reminder rides"), vec![entry]);
}

#[tokio::test]
async fn tool_result_intent_retries_tag_entry_and_delivery_cuts_without_acknowledging() {
    for cut in ["tag", "entry", "delivery"] {
        let mut h = hosted();
        let first =
            h.f.call(&owner(), "session.send", send("hello", "first"))
                .await
                .unwrap();
        let parent = first_user(&h);
        h.f.host
            .push_raw(&tool_step("a1", &parent, "c1", false).to_string());
        h.f.call(
            &owner(),
            "session.send",
            ordered("rides", json!(["tool_result", "steer", "idle_start"])),
        )
        .await
        .unwrap();
        set_row(&h, 1, &tool_step("a1", &parent, "c1", true));
        h.f.host.push_raw(&next_step("a2", &parent).to_string());
        h.f.runner.observe(&h.session_ref()).await;
        let sql = match cut {
            "tag" => "CREATE TRIGGER fail_landing BEFORE INSERT ON runner_tag_part WHEN NEW.mid LIKE 'thalamus-send-%' BEGIN SELECT RAISE(ABORT,'tag cut'); END;",
            "entry" => "CREATE TRIGGER fail_landing BEFORE INSERT ON harness_runner_entry WHEN NEW.origin='runner' BEGIN SELECT RAISE(ABORT,'entry cut'); END;",
            _ => "CREATE TRIGGER fail_landing BEFORE UPDATE ON harness_runner_send WHEN json_extract(NEW.record,'$.delivery')='tool_result' BEGIN SELECT RAISE(ABORT,'delivery cut'); END;",
        };
        h.f.store.with_conn(|conn| conn.execute_batch(sql)).unwrap();
        assert!(
            matches!(
                h.step().await,
                StepOutcome::Unavailable("tool_result_unrecorded")
            ),
            "{cut}"
        );
        let reply =
            h.f.call(&owner(), "send.status", json!({"send_id":"rides"}))
                .await
                .unwrap();
        assert!(
            reply.get("delivered").is_none(),
            "incomplete landing acknowledged at {cut}: {reply}"
        );
        let staged: String =
            h.f.store
                .with_conn(|conn| {
                    conn.query_row(
                        "SELECT record FROM harness_runner_landing_intent WHERE session_ref=?1",
                        [h.session_ref()],
                        |r| r.get(0),
                    )
                })
                .unwrap();
        let staged: Value = serde_json::from_str(&staged).unwrap();
        let at = staged["landing"]["at"].as_u64().unwrap();
        assert_eq!(
            h.f.history().len(),
            2,
            "entry escaped failed delivery commit at {cut}"
        );
        h.f.store
            .with_conn(|conn| conn.execute_batch("DROP TRIGGER fail_landing"))
            .unwrap();
        h.f.clock.fetch_add(1000, Ordering::SeqCst);
        h.restart();
        let append = appends(&h.step().await);
        assert_eq!(
            append,
            vec![Edit::Append {
                mid: "a1".into(),
                part: 1,
                text: "\n\nreminder rides".into(),
                field: Field::Output
            }]
        );
        let reply =
            h.f.call(&owner(), "send.status", json!({"send_id":"rides"}))
                .await
                .unwrap();
        assert_eq!(reply["run_id"], first["run_id"]);
        assert_eq!(reply["delivered"], json!({"as":"step","ref":"p-c1"}));
        let page = h.read().await;
        let own = holding(&page, "reminder rides");
        assert_eq!(own.len(), 1);
        assert_eq!(
            own[0]["written_at"], at,
            "retry changed first-written timestamp at {cut}"
        );
        assert_eq!(
            appends(&h.step().await),
            append,
            "lost shim reply changed append"
        );
    }
}

#[tokio::test]
async fn tool_result_replay_maps_native_id_after_sibling_reorder() {
    let h = hosted();
    h.f.call(&owner(), "session.send", send("hello", "first"))
        .await
        .unwrap();
    let parent = first_user(&h);
    h.f.host
        .push_raw(&tool_step("a1", &parent, "c1", false).to_string());
    h.f.call(
        &owner(),
        "session.send",
        ordered("rides", json!(["tool_result", "steer", "idle_start"])),
    )
    .await
    .unwrap();
    let mut completed = tool_step("a1", &parent, "c1", true);
    set_row(&h, 1, &completed);
    h.f.host.push_raw(&next_step("a2", &parent).to_string());
    assert!(matches!(
        appends(&h.step().await)[0],
        Edit::Append { part: 1, .. }
    ));
    completed["parts"].as_array_mut().unwrap().swap(0, 1);
    set_row(&h, 1, &completed);
    let page = h.read().await;
    assert_eq!(page["messages"][1]["message"]["parts"][0]["id"], "p-c1");
    let edits = appends(&h.step().await);
    assert!(
        matches!(&edits[0],Edit::Append{mid,part:0,text,..} if mid == "a1" && text == "\n\nreminder rides"),
        "landing followed a stale part position: {edits:?}"
    );
}

#[tokio::test]
async fn with_no_tool_result_coming_a_tool_result_send_falls_through() {
    let h = hosted();
    let first =
        h.f.call(&owner(), "session.send", send("hello", "first"))
            .await
            .unwrap();
    let parent = first_user(&h);
    // A run is in progress but the model asked for no tool: the next mode, steer, lands.
    let steered =
        h.f.call(
            &owner(),
            "session.send",
            ordered("steered", json!(["tool_result", "steer", "idle_start"])),
        )
        .await
        .unwrap();
    assert_eq!(steered["state"], "pending");
    assert!(matches!(h.step().await, StepOutcome::Send(_)));
    let steered =
        h.f.call(
            &owner(),
            "session.send",
            ordered("steered", json!(["tool_result", "steer", "idle_start"])),
        )
        .await
        .unwrap();
    assert_eq!(steered["run_id"], first["run_id"]);
    assert_eq!(steered["delivered"]["as"], "step");
    let page = h.read().await;
    assert_eq!(
        holding(&page, "reminder steered")[0]["delivered_as"],
        json!({"mode": "steer"})
    );

    // Held while a call runs, then the turn ends without sending its result: the send
    // falls through to idle_start and starts the next turn.
    h.f.host
        .push_raw(&tool_step("a1", &parent, "c1", false).to_string());
    let held = ordered("held", json!(["tool_result", "idle_start"]));
    assert_eq!(
        h.f.call(&owner(), "session.send", held.clone())
            .await
            .unwrap()["state"],
        "pending"
    );
    let mut aborted = tool_step("a1", &parent, "c1", true);
    aborted["info"]["finish"] = json!("stop");
    aborted["info"]["error"] =
        json!({"name": "MessageAbortedError", "data": {"message": "aborted"}});
    let id = h.f.host.only();
    {
        let mut sessions = h.f.host.sessions.lock().unwrap();
        let session = sessions.get_mut(&id).unwrap();
        let at = session.rows.len() - 1;
        session.rows[at] = aborted.to_string();
        session.busy = false;
    }
    let reply = h.f.call(&owner(), "session.send", held).await.unwrap();
    assert_ne!(reply["run_id"], first["run_id"], "{reply}");
    assert_eq!(reply["delivered"]["as"], "turn", "{reply}");
    assert_eq!(
        holding(&h.read().await, "reminder held")[0]["delivered_as"],
        json!({"mode": "idle_start"})
    );
}

#[tokio::test]
async fn under_a_compaction_view_the_send_follows_the_engines_edits_and_never_names_its_own_entry()
{
    let mut h = hosted();
    h.admit().await;
    let second =
        h.f.call(&owner(), "session.send", send("again", "second"))
            .await
            .unwrap();
    assert_eq!(second["state"], "active", "{second}");
    let parent = h.f.host.session(|s| {
        s.rows
            .iter()
            .rev()
            .map(|r| serde_json::from_str::<Value>(r).unwrap())
            .find(|r| r["info"]["role"] == "user")
            .unwrap()["info"]["id"]
            .clone()
    });
    let at = h.f.host.session(|s| s.rows.len());
    h.f.host
        .push_raw(&tool_step("a1", &parent, "c1", false).to_string());
    let rides = ordered("rides", json!(["tool_result", "steer"]));
    assert_eq!(
        h.f.call(&owner(), "session.send", rides).await.unwrap()["state"],
        "pending"
    );
    set_row(&h, at, &tool_step("a1", &parent, "c1", true));
    h.f.host.push_raw(&next_step("a2", &parent).to_string());
    let outcome = h.step().await;
    let StepOutcome::Send(rendered) = &outcome else {
        panic!("the step was not sent: {outcome:?}");
    };
    // The engine's own edits (the memory head, the tags) come first; the send is the
    // last edit, so a tag on the same output stays in front of the tool's text.
    assert!(rendered.edits.len() > 1, "{:?}", rendered.edits);
    let Some(Edit::Append {
        mid,
        part: 1,
        text: appended,
        field: Field::Output,
    }) = rendered.edits.last()
    else {
        panic!(
            "the last edit is not the send's append: {:?}",
            rendered.edits
        );
    };
    assert_eq!(mid, "a1");
    // The read entry renders exactly what the shim appended after the separator: the
    // entry's own tag, then its text. A read never claims a tag the model did not see.
    let page = h.read().await;
    let entry = holding(&page, "reminder rides")[0].clone();
    let tag = entry["tags"][0]["tag"]
        .as_str()
        .expect("the send's text is tagged");
    let text = entry["message"]["parts"][0]["text"].as_str().unwrap();
    assert_eq!(appended, &format!("\n\n{tag} {text}"), "{entry}");
    // OpenCode's array never holds the runner's own entry, so no edit may address it.
    let own = entry["mid"].as_str().unwrap().to_owned();
    let names = serde_json::to_string(&rendered.edits).unwrap();
    assert!(!names.contains(&own), "{names}");
    // The same view is replayed unchanged, version included, across a restart too.
    let StepOutcome::Send(again) = h.step().await else {
        panic!("the replayed step was not sent");
    };
    assert_eq!(again.edits, rendered.edits);
    assert_eq!(again.version, rendered.version);
    h.restart();
    let StepOutcome::Send(resumed) = h.step().await else {
        panic!("the step after a restart was not sent");
    };
    assert_eq!(resumed.edits, rendered.edits);
    assert_eq!(holding(&h.read().await, "reminder rides"), vec![entry]);
}

#[tokio::test]
async fn pending_tool_result_send_is_retractable_before_its_boundary() {
    let h = hosted();
    h.f.call(&owner(), "session.send", send("hello", "first"))
        .await
        .unwrap();
    let parent = first_user(&h);
    h.f.host
        .push_raw(&tool_step("a1", &parent, "c1", false).to_string());
    let pending =
        h.f.call(
            &owner(),
            "session.send",
            ordered("withdrawn", json!(["tool_result"])),
        )
        .await
        .unwrap();
    assert_eq!(pending["state"], "pending");
    let submission = pending["submission_id"]
        .as_str()
        .expect("pending send has a submission id");
    for expected in ["retracted", "not_pending"] {
        assert_eq!(
            h.f.call(
                &owner(),
                "session.retract",
                json!({"submission_id":submission})
            )
            .await
            .unwrap(),
            expected
        );
    }
    set_row(&h, 1, &tool_step("a1", &parent, "c1", true));
    h.f.host.push_raw(&next_step("a2", &parent).to_string());
    assert!(appends(&h.step().await).is_empty());
    assert!(holding(&h.read().await, "reminder withdrawn").is_empty());
    assert!(!h
        .f
        .host
        .session(|s| s.rows.join(""))
        .contains("reminder withdrawn"));
}
