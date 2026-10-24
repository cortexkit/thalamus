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
    use crate::bridge::shim_v4::{AppliedLanding, Batch, Step, WindowIngest};
    for cut in ["tag", "entry", "delivery"] {
        let mut h = hosted();
        let mut hello = send("hello", "first");
        hello["plan"] = super::compaction_tests::rendering_plan();
        let first = h.f.call(&owner(), "session.send", hello).await.unwrap();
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
        let offered =
            h.f.runner.open(&h.session_ref()).await.unwrap().fields["pending_landings"][0].clone();
        set_row(&h, 1, &tool_step("a1", &parent, "c1", true));
        h.f.host.push_raw(&next_step("a2", &parent).to_string());
        h.f.observe(&h.session_ref()).await;
        let lineage =
            h.f.runner
                .session(&h.session_ref())
                .unwrap()
                .unwrap()
                .lineage;
        // The plugin persisted these exact rendered bytes before it returned the
        // request. A lost module commit retries the same proof, not a new render.
        let evidence = || Batch {
            lineage: lineage.clone(),
            base: None,
            messages: vec![],
            steps: vec![Step {
                included_through_mid: Some("a1".into()),
                landings: vec![AppliedLanding {
                    id: offered["id"].as_str().unwrap().into(),
                    slot: offered["slot"].as_str().unwrap().into(),
                    mid: "a1".into(),
                    part: 1,
                    call_key: "p-c1".into(),
                    tag: Some(4),
                    rendered_sha256: format!(
                        "{:x}",
                        sha2::Sha256::digest("\n\n§4§ reminder rides".as_bytes())
                    ),
                }],
                ..Default::default()
            }],
            refusal: None,
            resync: None,
        };
        let sql = match cut {
            "tag" => "CREATE TRIGGER fail_landing BEFORE UPDATE ON runner_tag_session BEGIN SELECT RAISE(ABORT,'tag cut'); END;",
            "entry" => "CREATE TRIGGER fail_landing BEFORE INSERT ON harness_runner_entry WHEN NEW.origin='runner' BEGIN SELECT RAISE(ABORT,'entry cut'); END;",
            _ => "CREATE TRIGGER fail_landing BEFORE UPDATE ON harness_runner_send WHEN json_extract(NEW.record,'$.delivery')='tool_result' BEGIN SELECT RAISE(ABORT,'delivery cut'); END;",
        };
        h.f.store.with_conn(|conn| conn.execute_batch(sql)).unwrap();
        assert_eq!(
            h.f.runner
                .batch(&h.session_ref(), evidence())
                .await
                .unwrap_err(),
            "window_ingest_failed",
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
        assert_eq!(
            h.f.history().len(),
            2,
            "entry escaped failed commit at {cut}"
        );
        h.f.store
            .with_conn(|conn| conn.execute_batch("DROP TRIGGER fail_landing"))
            .unwrap();
        h.f.clock.fetch_add(1000, Ordering::SeqCst);
        h.restart();
        h.f.runner
            .batch(&h.session_ref(), evidence())
            .await
            .unwrap();
        let append = appends(&h.step().await);
        assert_eq!(
            append,
            vec![Edit::Append {
                mid: "a1".into(),
                part: 1,
                text: "\n\n§4§ reminder rides".into(),
                field: Field::Output
            }]
        );
        let reply =
            h.f.call(&owner(), "send.status", json!({"send_id":"rides"}))
                .await
                .unwrap();
        assert_eq!(reply["run_id"], first["run_id"]);
        assert_eq!(reply["delivered"], json!({"as":"step","ref":"p-c1"}));
        let own = holding(&h.read().await, "reminder rides");
        assert_eq!(own.len(), 1);
        let at = own[0]["written_at"].clone();
        h.f.clock.fetch_add(1000, Ordering::SeqCst);
        h.restart();
        h.f.runner
            .batch(&h.session_ref(), evidence())
            .await
            .unwrap();
        assert_eq!(
            holding(&h.read().await, "reminder rides")[0]["written_at"],
            at,
            "retry changed committed timestamp at {cut}"
        );
        assert_eq!(
            appends(&h.step().await),
            append,
            "lost reply changed append"
        );
    }
}

#[tokio::test]
#[ignore = "pending S6: shim resync batch becomes a lineage change"]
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

/// One assistant step whose tool call `c1` is followed by text the model wrote after
/// it, as a provider that interleaves text and calls stores it.
fn call_then_text(parent: &Value, finished: bool) -> Value {
    let status = if finished { "completed" } else { "running" };
    let mut info =
        json!({"id": "a1", "role": "assistant", "parentID": parent, "time": {"created": 5}});
    if finished {
        info["finish"] = json!("tool-calls");
        info["time"]["completed"] = json!(6);
    }
    json!({"info": info, "parts": [
        tool("c1", status),
        {"id": "a1-after", "type": "text", "text": "text after the call"}]})
}

/// The tag a read page shows for `mid`'s part `part`.
fn tag_of(page: &Value, mid: &str, part: usize) -> Option<String> {
    page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["mid"] == mid)?["tags"][part]["tag"]
        .as_str()
        .map(str::to_owned)
}

/// A send delivered with a tool result renders inside that result, so the model's text
/// written after the result in the same step moves one number on. A number the model
/// or a reader saw never changes on one lineage: the landing moves the session to a
/// new lineage, and the step renders the new numbers there, never the old ones beside
/// the send's.
#[tokio::test]
#[ignore = "pending S6: shim resync batch becomes a lineage change"]
async fn a_landing_that_renumbers_shown_parts_moves_the_session_to_a_new_lineage() {
    let h = hosted();
    let mut hello = send("hello", "first");
    hello["plan"] = super::compaction_tests::rendering_plan();
    h.f.call(&owner(), "session.send", hello).await.unwrap();
    let parent = first_user(&h);
    h.f.host
        .push_raw(&call_then_text(&parent, false).to_string());
    h.f.call(
        &owner(),
        "session.send",
        ordered("rides", json!(["tool_result", "steer", "idle_start"])),
    )
    .await
    .unwrap();
    set_row(&h, 1, &call_then_text(&parent, true));
    h.f.host.push_raw(&next_step("a2", &parent).to_string());
    h.f.observe(&h.session_ref()).await;
    let before = h.read().await;
    assert_eq!(tag_of(&before, "a1", 0).as_deref(), Some("§2§"));
    assert_eq!(tag_of(&before, "a1", 1).as_deref(), Some("§3§"));
    let outcome = h.step().await;
    let StepOutcome::Send(_) = &outcome else {
        panic!("the step was not sent: {outcome:?}");
    };
    // The send follows the tool result carrying it, and the text after the call is
    // rendered with its new number in the same request.
    assert_eq!(
        appends(&outcome),
        vec![Edit::Append {
            mid: "a1".into(),
            part: 0,
            text: "\n\n§3§ reminder rides".into(),
            field: Field::Output
        }]
    );
    let after = h.read().await;
    assert_ne!(
        after["lineage_id"], before["lineage_id"],
        "a shown number changed on the same lineage"
    );
    assert_eq!(tag_of(&after, "a1", 1).as_deref(), Some("§4§"));
}

/// One finished assistant step holding call `c1` in `state`, then text after it.
fn step_with_call(parent: &Value, state: Value) -> Value {
    json!({"info": {"id": "a1", "role": "assistant", "parentID": parent, "finish": "tool-calls",
        "time": {"created": 5, "completed": 6}},
        "parts": [
            {"id": "p-c1", "type": "tool", "callID": "c1", "tool": "read", "state": state},
            {"id": "a1-after", "type": "text", "text": "text after the call"}]})
}

/// A failed call's error text is its result's text (OpenCode sends it to the model as
/// the call's result): it counts, the step renders its number on that string, and a
/// resolve answers it as stored, uncleaned like any tool output.
#[tokio::test]
async fn a_failed_tool_result_is_numbered_rendered_and_resolved() {
    let h = hosted();
    let mut hello = send("hello", "first");
    hello["plan"] = super::compaction_tests::rendering_plan();
    h.f.call(&owner(), "session.send", hello).await.unwrap();
    let parent = first_user(&h);
    let failed = json!({"status": "error", "input": {}, "error": "no such file §4§",
        "time": {"start": 5, "end": 6}});
    h.f.host
        .push_raw(&step_with_call(&parent, failed).to_string());
    h.f.host.push_raw(&next_step("a2", &parent).to_string());
    h.f.observe(&h.session_ref()).await;
    let page = h.read().await;
    assert_eq!(tag_of(&page, "a1", 0).as_deref(), Some("§2§"));
    assert_eq!(tag_of(&page, "a1", 1).as_deref(), Some("§3§"));
    let StepOutcome::Send(_) = h.step().await else {
        panic!("the step was not sent");
    };
    let resolved =
        h.f.call(&owner(), "session.resolve", json!({"tag": "§2§"}))
            .await
            .unwrap();
    assert_eq!(resolved["content"], "no such file §4§");
    assert_eq!(resolved["part"], "0");
    assert_eq!(resolved["mid"], "a1");
}

/// A call still running counts nowhere. When the host later records its result, the
/// stored message changed, so the session moves to a new lineage: the parts after the
/// call take new numbers only there, never on the lineage a reader already saw. The
/// renumbering waits for the next step boundary (the runner cannot tell from the
/// stored rows alone whether a step is still running tools that were given the old
/// numbers), so until then a read refuses as retryable rather than serve a part
/// without its number.
///
/// The host stays busy throughout: the run that the first send started is still
/// active. An idle host applies the renumbering at once instead
/// (`a_revert_while_idle_is_read_at_once_with_new_numbers_on_a_new_lineage`).
#[tokio::test]
#[ignore = "pending S6: shim resync batch becomes a lineage change"]
async fn a_call_finishing_later_renumbers_only_on_a_new_lineage() {
    let h = hosted();
    let mut hello = send("hello", "first");
    hello["plan"] = super::compaction_tests::rendering_plan();
    h.f.call(&owner(), "session.send", hello).await.unwrap();
    let parent = first_user(&h);
    let running = json!({"status": "running", "input": {}, "time": {"start": 5}});
    h.f.host
        .push_raw(&step_with_call(&parent, running).to_string());
    h.f.observe(&h.session_ref()).await;
    let before = h.read().await;
    assert_eq!(
        tag_of(&before, "a1", 0),
        None,
        "a running call counts nowhere"
    );
    assert_eq!(tag_of(&before, "a1", 1).as_deref(), Some("§2§"));
    let done = json!({"status": "completed", "input": {}, "output": "contents",
        "title": "read", "metadata": {}, "time": {"start": 5, "end": 6}});
    set_row(&h, 1, &step_with_call(&parent, done));
    h.f.observe(&h.session_ref()).await;
    let waiting =
        h.f.call(&owner(), "session.read", json!({}))
            .await
            .expect_err("a read served numbers the step boundary has not adopted");
    assert_eq!(waiting.code, "transient", "{waiting:?}");
    h.f.host.push_raw(&next_step("a2", &parent).to_string());
    let StepOutcome::Send(_) = h.step().await else {
        panic!("the step was not sent");
    };
    let after = h.read().await;
    assert_ne!(
        after["lineage_id"], before["lineage_id"],
        "a shown number changed on the same lineage"
    );
    assert_eq!(tag_of(&after, "a1", 0).as_deref(), Some("§2§"));
    assert_eq!(tag_of(&after, "a1", 1).as_deref(), Some("§3§"));
}

/// The host's history changes while no run is active: an earlier message is gone, as
/// after a revert, so the message after it moves one number down. No step is running
/// whose tools could hold the old numbers, so the new numbering applies at once, on a
/// new lineage: a read straight after shows the new numbers and does not refuse.
#[tokio::test]
#[ignore = "pending S6: shim resync batch becomes a lineage change"]
async fn a_revert_while_idle_is_read_at_once_with_new_numbers_on_a_new_lineage() {
    let h = hosted();
    let mut hello = send("hello", "first");
    hello["plan"] = super::compaction_tests::rendering_plan();
    h.f.call(&owner(), "session.send", hello).await.unwrap();
    let parent = first_user(&h);
    // The run ends with an answer, and the host is idle from here on.
    h.f.host.answer(&h.f.host.only(), "general kenobi", None);
    let later = json!({"info": {"id": "a2", "role": "assistant", "parentID": parent,
        "finish": "stop", "time": {"created": 8, "completed": 9}},
        "parts": [{"id": "a2-text", "type": "text", "text": "later"}]});
    h.f.host.push_raw(&later.to_string());
    h.f.observe(&h.session_ref()).await;
    let before = h.read().await;
    let answer = h.f.host.session(|s| {
        serde_json::from_str::<Value>(&s.rows[1]).unwrap()["info"]["id"]
            .as_str()
            .unwrap()
            .to_owned()
    });
    assert_eq!(tag_of(&before, &answer, 0).as_deref(), Some("§2§"));
    assert_eq!(tag_of(&before, "a2", 0).as_deref(), Some("§3§"));
    let id = h.f.host.only();
    h.f.host
        .sessions
        .lock()
        .unwrap()
        .get_mut(&id)
        .unwrap()
        .rows
        .remove(1);
    h.f.observe(&h.session_ref()).await;
    let after = h.read().await;
    assert_ne!(
        after["lineage_id"], before["lineage_id"],
        "a shown number changed on the same lineage"
    );
    assert_eq!(
        tag_of(&after, &answer, 0),
        None,
        "the reverted answer is gone"
    );
    assert_eq!(tag_of(&after, "a2", 0).as_deref(), Some("§2§"));
}

#[tokio::test]
async fn uploads_tool_result_delivery_keeps_files_in_history_and_replay() {
    use base64::Engine;
    use cortexkit_role_llm_runner::content_digest::sha256_hex;
    let mut h = hosted();
    h.f.call(&owner(), "session.send", send("hello", "first"))
        .await
        .unwrap();
    let id =
        h.f.call(
            &owner(),
            "session.upload_begin",
            json!({"mime":"image/png","bytes":3,"sha256":sha256_hex(b"abc")}),
        )
        .await
        .unwrap()["upload_id"]
            .as_str()
            .unwrap()
            .to_owned();
    h.f.call(&owner(),"session.upload_append",json!({"upload_id":id,"offset":0,"data":base64::engine::general_purpose::STANDARD.encode(b"abc")})).await.unwrap();
    h.f.call(&owner(), "session.upload_commit", json!({"upload_id":id}))
        .await
        .unwrap();
    let parent = first_user(&h);
    h.f.host
        .push_raw(&tool_step("a1", &parent, "c1", false).to_string());
    let mut params = ordered("media", json!(["tool_result", "steer", "idle_start"]));
    params["content"] = json!([{"type":"upload","upload_id":id}]);
    h.f.call(&owner(), "session.send", params).await.unwrap();
    set_row(&h, 1, &tool_step("a1", &parent, "c1", true));
    h.f.host.push_raw(&next_step("a2", &parent).to_string());
    let inserted = |outcome: StepOutcome| -> Vec<Edit> {
        let StepOutcome::Send(rendered) = outcome else {
            panic!("step refused: {outcome:?}")
        };
        rendered
            .edits
            .into_iter()
            .filter(|edit| matches!(edit, Edit::Insert { .. }))
            .collect()
    };
    let files = inserted(h.step().await);
    assert_eq!(files.len(), 1);
    let Edit::Insert { messages, .. } = &files[0] else {
        unreachable!()
    };
    assert_eq!(messages[0]["parts"].as_array().unwrap().len(), 1);
    assert_eq!(messages[0]["parts"][0]["url"], "data:image/png;base64,YWJj");
    let page =
        h.f.call(
            &owner(),
            "session.read",
            json!({"from_ordinal":0,"media":"blocks"}),
        )
        .await
        .unwrap();
    let stored = holding(&page, "reminder media");
    assert_eq!(
        stored[0]["message"]["parts"][1]["url"],
        "data:image/png;base64,YWJj"
    );
    assert_eq!(
        h.f.call(
            &owner(),
            "session.media_read",
            json!({"sha256":sha256_hex(b"abc"),"offset":0,"length":3})
        )
        .await
        .unwrap()["data"],
        "YWJj"
    );
    h.restart();
    assert_eq!(inserted(h.step().await), files);
}
