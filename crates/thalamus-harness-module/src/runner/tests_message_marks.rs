//! llm-runner `message_marks`: a send may say whose words it carries (`speaks_for`) or
//! that it is the sending module's own automatic message (`notice`). The marks are
//! checked against the identities the daemon attested on the route, refused before
//! anything is written, kept with the send's record and served beside the sender of the
//! message the send wrote, never inside it.
use super::tests::{binding_as, fixture, owner, Fixture};
use super::*;

fn marked(prompt: &str, send_id: &str, marks: Value) -> Value {
    let mut send = json!({"prompt": prompt, "send_id": send_id,
        "model": {"provider": "anthropic", "model": "claude-opus-5"}});
    send.as_object_mut()
        .unwrap()
        .extend(marks.as_object().unwrap().clone());
    send
}

/// The user entry a send wrote, as a read with display facts serves it, its raw history
/// entry and its display row.
async fn served(f: &Fixture, prompt: &str) -> (Value, Value, Value, Value) {
    let find = |page: &Value, body: &dyn Fn(&Value) -> bool| {
        page["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| body(entry))
            .cloned()
            .unwrap_or_else(|| panic!("no entry for {prompt}: {page}"))
    };
    let sent = |entry: &Value| {
        entry["message"]["parts"]
            .as_array()
            .is_some_and(|parts| parts.iter().any(|part| part["text"] == prompt))
    };
    let facts = f
        .call(
            &owner(),
            "session.read",
            json!({"from_ordinal": 1, "include_display_facts": true}),
        )
        .await
        .unwrap();
    let plain = f
        .call(&owner(), "session.read", json!({"from_ordinal": 1}))
        .await
        .unwrap();
    let history = f
        .call(&owner(), "session.history", json!({"limit": 50}))
        .await
        .unwrap();
    let display = f
        .call(
            &owner(),
            "session.history",
            json!({"limit": 50, "form": "display"}),
        )
        .await
        .unwrap();
    (
        find(&facts, &sent),
        find(&plain, &sent),
        find(&history, &sent),
        find(&display, &|entry: &Value| entry["row"]["text"] == prompt)["row"].clone(),
    )
}

#[tokio::test]
async fn a_send_speaking_for_an_agent_is_served_with_that_mark_beside_its_sender() {
    let f = fixture();
    f.call(
        &owner(),
        "session.send",
        marked(
            "from agent a",
            "a",
            json!({"speaks_for": {"agent_id": "agent-a"}}),
        ),
    )
    .await
    .unwrap();
    f.host.answer(&f.host.only(), "done", None);
    let before = f.call(&owner(), "session.head", json!({})).await.unwrap();
    let (facts, plain, history, row) = served(&f, "from agent a").await;
    for surface in [&facts, &history, &row] {
        assert_eq!(surface["sender"], "prefrontal-core", "{surface}");
        assert_eq!(
            surface["speaks_for"],
            json!({"agent_id": "agent-a"}),
            "{surface}"
        );
        assert!(surface.get("notice").is_none(), "{surface}");
    }
    // Never in a default read, and never inside a stored body.
    assert!(plain.get("speaks_for").is_none() && plain.get("sender").is_none());
    for entry in [&facts, &plain, &history] {
        assert!(!entry["message"].to_string().contains("agent-a"), "{entry}");
    }
    let after = f.call(&owner(), "session.head", json!({})).await.unwrap();
    assert_eq!(after["history_version"], before["history_version"]);
}

#[tokio::test]
async fn a_modules_own_notice_is_served_marked_and_a_false_notice_is_no_mark() {
    let f = fixture();
    f.call(
        &owner(),
        "session.send",
        marked("automatic", "a", json!({"notice": true})),
    )
    .await
    .unwrap();
    f.host.answer(&f.host.only(), "done", None);
    let (facts, _, history, row) = served(&f, "automatic").await;
    for surface in [&facts, &history, &row] {
        assert_eq!(surface["notice"], true, "{surface}");
        assert!(surface.get("speaks_for").is_none(), "{surface}");
    }
    let f = fixture();
    f.call(
        &owner(),
        "session.send",
        marked("ordinary", "a", json!({"notice": false})),
    )
    .await
    .unwrap();
    f.host.answer(&f.host.only(), "done", None);
    let (facts, _, history, row) = served(&f, "ordinary").await;
    for surface in [&facts, &history, &row] {
        assert_eq!(surface["sender"], "prefrontal-core", "{surface}");
        assert!(surface.get("notice").is_none(), "{surface}");
    }
    let record: Vec<Value> = f
        .runner
        .store
        .read(&owner().session_ref().unwrap(), |tx| tx.sends())
        .unwrap();
    assert!(
        record.iter().all(|send| send.get("marks").is_none()),
        "a false notice is not stored: {record:?}"
    );
}

/// Everything a refused send could have written: the session record, its sends and its
/// events. Callers observe the host's own progress first, so only the send can change
/// them.
fn written(f: &Fixture) -> (Value, Vec<Value>, usize) {
    let reference = owner().session_ref().unwrap();
    let (session, sends) = f
        .runner
        .store
        .read(&reference, |tx| {
            Ok((tx.session::<Value>()?.unwrap(), tx.sends()?))
        })
        .unwrap();
    let events = f
        .runner
        .store
        .events_after(&reference, None, 100_000)
        .unwrap();
    (session, sends, events.len())
}

/// Both marks at once contradict each other, and the refusal names `notice`. It comes
/// before anything is written, even on a parked session a send would otherwise wake.
#[tokio::test]
async fn both_marks_are_refused_before_anything_is_written() {
    let f = fixture();
    f.call(&owner(), "session.send", marked("first", "a", json!({})))
        .await
        .unwrap();
    f.host.answer(&f.host.only(), "done", None);
    f.call(&owner(), "session.head", json!({})).await.unwrap();
    let reference = owner().session_ref().unwrap();
    f.runner
        .store
        .write(&reference, |tx| {
            let mut session: SessionRecord = tx.session()?.unwrap();
            session.parked = true;
            tx.put_session(&session, f.runner.now())
        })
        .unwrap();
    let before = written(&f);
    let refused = f
        .call(
            &owner(),
            "session.send",
            marked(
                "both",
                "b",
                json!({"speaks_for": {"agent_id": "agent-a"}, "notice": true}),
            ),
        )
        .await
        .unwrap_err();
    assert_eq!(refused.code, errors::INVALID_PARAMS);
    assert_eq!(refused.detail.unwrap()["field"], "notice");
    assert_eq!(written(&f), before, "the refused send wrote something");
}

/// Only the owner of the route's scope may carry another agent's words, whatever the
/// plan grants the sender; an invalid agent id is refused naming it.
#[tokio::test]
async fn speaks_for_is_the_scope_owners_and_needs_a_valid_agent_id() {
    let f = fixture();
    f.call(&owner(), "session.send", marked("first", "a", json!({})))
        .await
        .unwrap();
    f.host.answer(&f.host.only(), "done", None);
    let reference = owner().session_ref().unwrap();
    f.runner
        .store
        .write(&reference, |tx| {
            let mut session: SessionRecord = tx.session()?.unwrap();
            session.senders =
                serde_json::from_value(json!([{"module":"aft","idle_start":true}])).unwrap();
            tx.put_session(&session, f.runner.now())
        })
        .unwrap();
    f.call(&owner(), "session.head", json!({})).await.unwrap();
    let before = written(&f);
    // `aft` sends under the same scope, which `prefrontal-core` owns.
    let refused = f
        .call(
            &binding_as("aft"),
            "session.send",
            marked(
                "carried",
                "b",
                json!({"speaks_for": {"agent_id": "agent-a"}, "delivery": ["idle_start"]}),
            ),
        )
        .await
        .unwrap_err();
    assert_eq!(refused.code, errors::INVALID_PARAMS);
    assert_eq!(refused.detail.unwrap()["field"], "speaks_for");
    for agent in [
        json!(""),
        json!("x".repeat(129)),
        json!("tab\there"),
        json!(7),
    ] {
        let refused = f
            .call(
                &owner(),
                "session.send",
                marked("bad id", "c", json!({"speaks_for": {"agent_id": agent}})),
            )
            .await
            .unwrap_err();
        assert_eq!(refused.detail.unwrap()["field"], "speaks_for.agent_id");
    }
    assert_eq!(written(&f), before);
    // The same sender's own automatic message needs no ownership.
    f.call(
        &binding_as("aft"),
        "session.send",
        marked(
            "aft notice",
            "d",
            json!({"notice": true, "delivery": ["idle_start"]}),
        ),
    )
    .await
    .unwrap();
}

/// A runner that doesn't declare the group refuses either mark by name, as an older
/// runner's strict decoding would.
#[test]
fn a_runner_without_the_group_refuses_each_mark_by_name() {
    let groups: Vec<&str> = GROUPS_PI
        .iter()
        .copied()
        .filter(|group| *group != groups::MESSAGE_MARKS)
        .collect();
    for (marks, field) in [
        (json!({"speaks_for": {"agent_id": "agent-a"}}), "speaks_for"),
        (json!({"notice": true}), "notice"),
        (json!({"notice": false}), "notice"),
    ] {
        let refused =
            super::send::message_marks(&owner(), &groups, marks.as_object().unwrap()).unwrap_err();
        assert_eq!(refused.detail.unwrap()["field"], field, "{marks}");
    }
    assert_eq!(
        super::send::message_marks(&owner(), &groups, &Map::new()).unwrap(),
        Default::default()
    );
}
