//! llm-runner `message_marks`: a send may say whose words it carries (`speaks_for`) or
//! that it is the sending module's own automatic message (`notice`). The marks are
//! checked against the identities the daemon attested on the route, refused before
//! anything is written, kept with the send's record and served beside the sender of the
//! message the send wrote, never inside it. Under `notice_with_speaks_for` both marks may
//! go on one send, and `speaks_for` may name the agent.
use super::stand_in::{binding_as, fixture, owner, Fixture};
use super::*;

/// A runner that doesn't declare the group refuses either mark by name, as an older
/// runner's strict decoding would.
#[test]
fn a_runner_without_the_group_refuses_each_mark_by_name() {
    let groups: Vec<&str> = GROUPS_PI
        .iter()
        .copied()
        .filter(|group| *group != groups::MESSAGE_MARKS && *group != groups::NOTICE_WITH_SPEAKS_FOR)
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
    let sent = |entry: &Value| entry["message"]["text"] == prompt;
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
async fn a_modules_own_notice_is_served_marked_and_a_false_notice_is_no_mark() {
    let f = fixture();
    f.call(
        &owner(),
        "session.send",
        marked("automatic", "a", json!({"notice": true})),
    )
    .await
    .unwrap();
    f.handover_finished(&owner().session_ref().unwrap()).await;
    f.host.answer(&f.host.only(), "done");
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
    f.handover_finished(&owner().session_ref().unwrap()).await;
    f.host.answer(&f.host.only(), "done");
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

/// Only the owner of the route's scope may carry another agent's words, whatever the
/// plan grants the sender; an invalid agent id is refused naming it.
#[tokio::test]
async fn speaks_for_is_the_scope_owners_and_needs_a_valid_agent_id() {
    let f = fixture();
    f.call(&owner(), "session.send", marked("first", "a", json!({})))
        .await
        .unwrap();
    f.handover_finished(&owner().session_ref().unwrap()).await;
    f.host.answer(&f.host.only(), "done");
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

/// Rewrites send `send_id`'s record as a build from before `notice_maps` wrote it: the
/// same record without that member. Answers whether the record had it to remove.
pub(super) fn as_older_record(f: &Fixture, send_id: &str) -> bool {
    let reference = owner().session_ref().unwrap();
    f.runner
        .store
        .write(&reference, |tx| {
            let sends: Vec<Value> = tx.sends()?;
            let mut send = sends
                .into_iter()
                .find(|send| {
                    super::notices::caller_send_id(send["send_id"].as_str().unwrap()) == send_id
                })
                .unwrap_or_else(|| panic!("no send {send_id}"));
            let had = send.as_object_mut().unwrap().remove("notice_maps");
            tx.put_send(send["send_id"].as_str().unwrap(), &send)?;
            Ok(had == Some(Value::Bool(true)))
        })
        .unwrap()
}

/// Compaction entries name an owner's notice, such as core's inbox bundle (an owner's
/// plain send marked `notice: true`), by a notice origin naming the owner, when the send
/// was accepted by a build that records `notice_maps`, so a provider's notice sweep can
/// drop it and its context map doesn't count it as the person's words. The same send on
/// a record written before that field existed maps exactly as it was mapped and served
/// before: no origin, the same entry digest. The owner's unmarked sends stay turns, and
/// a kept notice still carries `keep`.
#[tokio::test]
async fn an_owners_notice_maps_with_an_origin_and_an_older_record_keeps_its_digest() {
    use cortexkit_role_compaction::read::NoticeOrigin;
    let f = fixture();
    for (prompt, send_id, marks) in [
        ("inbox bundle", "inbox", json!({"notice": true})),
        ("older bundle", "older", json!({"notice": true})),
        ("person words", "words", json!({})),
        ("kept words", "kept", json!({"notice": true, "keep": true})),
    ] {
        f.call(&owner(), "session.send", marked(prompt, send_id, marks))
            .await
            .unwrap();
        f.handover_finished(&owner().session_ref().unwrap()).await;
        f.host.answer(&f.host.only(), "done");
    }
    // Only a notice-marked send's record carries the field.
    let reference = owner().session_ref().unwrap();
    let sends: Vec<Value> = f.runner.store.read(&reference, |tx| tx.sends()).unwrap();
    let field = |key: &str| {
        sends
            .iter()
            .find(|send| send["send_id"].as_str().unwrap().contains(key))
            .unwrap()
            .get("notice_maps")
            .cloned()
    };
    assert_eq!(field("inbox"), Some(json!(true)));
    assert_eq!(field("words"), None, "{sends:?}");
    assert!(as_older_record(&f, "older"));
    let session = f.runner.session(&reference).unwrap().unwrap();
    let messages = f
        .call(&owner(), "session.read", json!({"from_ordinal": 1}))
        .await
        .unwrap()["messages"]
        .as_array()
        .unwrap()
        .clone();
    let row = |text: &str| {
        messages
            .iter()
            .find(|entry| entry["message"]["text"] == text)
            .unwrap_or_else(|| panic!("no message {text}"))["message"]
            .clone()
    };
    let rows = ["inbox bundle", "older bundle", "person words", "kept words"].map(row);
    let known = f
        .runner
        .compaction_known(&reference, &session, &rows[..])
        .await
        .unwrap();
    let origin = |row: &Value| known.notices.get(row["id"].as_str().unwrap()).cloned();
    let [inbox, older, words, kept] = &rows;
    let owner_origin = NoticeOrigin::new("prefrontal-core");
    assert_eq!(origin(inbox), Some(owner_origin.clone()));
    assert_eq!(origin(older), None, "{:?}", known.notices);
    assert_eq!(origin(words), None, "{:?}", known.notices);
    assert_eq!(origin(kept), Some(owner_origin.clone().with_keep(true)));
    // Each entry as this build maps it, against the entry as it was mapped before the
    // notice mark counted: the older record's and the unmarked send's entries are the
    // same bytes under the same digest; the bundle's names the owner as its sender.
    let mapped = |row: &Value, known: &crate::neutral::Known| {
        crate::neutral::opencode2::entries(std::slice::from_ref(row), 1, known).unwrap()[0].clone()
    };
    let before = crate::neutral::Known::default();
    assert_eq!(mapped(older, &known), mapped(older, &before));
    assert_eq!(mapped(words, &known), mapped(words, &before));
    let bundle = mapped(inbox, &known);
    assert_eq!(bundle.notice, Some(owner_origin));
    assert_ne!(bundle.digest, mapped(inbox, &before).digest);
}

/// llm-runner `notice_with_speaks_for` (§9.7.3a): all three hosts declare it, and on
/// them a scope owner's send may carry both marks at once and name the agent, with the
/// name checked as the contract's grammar says (1 to 64 printable ASCII bytes). Without
/// the group, both marks together are refused naming `notice`, and a
/// name naming `speaks_for.name`, as before.
#[test]
fn both_marks_and_an_agents_name_need_notice_with_speaks_for() {
    for groups in [GROUPS_PI, GROUPS_OPENCODE2, GROUPS_CLAUDE_CODE] {
        assert!(groups.contains(&groups::NOTICE_WITH_SPEAKS_FOR));
    }
    let both = json!({"notice": true, "speaks_for": {"agent_id": "agent-a", "name": "Ada"}});
    for groups in [GROUPS_PI, GROUPS_OPENCODE2, GROUPS_CLAUDE_CODE] {
        let marks =
            super::send::message_marks(&owner(), groups, both.as_object().unwrap()).unwrap();
        assert_eq!(serde_json::to_value(marks).unwrap(), both);
        for name in [
            json!(""),
            json!("x".repeat(65)),
            json!("tab\there"),
            json!("é"),
            json!(7),
            Value::Null,
        ] {
            let send = json!({"speaks_for": {"agent_id": "agent-a", "name": name}});
            let refused = super::send::message_marks(&owner(), groups, send.as_object().unwrap())
                .unwrap_err();
            assert_eq!(
                refused.detail.unwrap()["field"],
                "speaks_for.name",
                "{send}"
            );
        }
        let longest = json!({"speaks_for": {"agent_id": "agent-a", "name": "x".repeat(64)}});
        super::send::message_marks(&owner(), groups, longest.as_object().unwrap()).unwrap();
    }
    let without: Vec<&str> = GROUPS_PI
        .iter()
        .copied()
        .filter(|group| *group != groups::NOTICE_WITH_SPEAKS_FOR)
        .collect();
    for groups in [&without[..]] {
        for (marks, field) in [
            (
                json!({"notice": true, "speaks_for": {"agent_id": "agent-a"}}),
                "notice",
            ),
            (
                json!({"speaks_for": {"agent_id": "agent-a", "name": "Ada"}}),
                "speaks_for.name",
            ),
        ] {
            let refused = super::send::message_marks(&owner(), groups, marks.as_object().unwrap())
                .unwrap_err();
            assert_eq!(refused.detail.unwrap()["field"], field, "{marks}");
        }
    }
}

/// On a runner declaring `notice_with_speaks_for`, an agent's words relayed as a notice,
/// and an agent's named brief, are accepted, stored with the agent's name on the send's
/// record, and served with it on reads with display facts, raw history and display rows,
/// never in the stored message or a default read.
#[tokio::test]
async fn a_relayed_agent_notice_is_served_with_the_agents_name() {
    for (prompt, marks) in [
        (
            "relayed wake",
            json!({"notice": true, "speaks_for": {"agent_id": "agent-a", "name": "Ada"}}),
        ),
        (
            "named brief",
            json!({"speaks_for": {"agent_id": "agent-a", "name": "Ada"}}),
        ),
    ] {
        let f = fixture();
        f.call(&owner(), "session.send", marked(prompt, "a", marks.clone()))
            .await
            .unwrap_or_else(|refusal| panic!("{marks} refused: {refusal:?}"));
        f.handover_finished(&owner().session_ref().unwrap()).await;
        f.host.answer(&f.host.only(), "done");
        let (facts, plain, history, row) = served(&f, prompt).await;
        for surface in [&facts, &history, &row] {
            assert_eq!(surface["speaks_for"], marks["speaks_for"], "{surface}");
            assert_eq!(surface.get("notice"), marks.get("notice"), "{surface}");
        }
        assert!(plain.get("speaks_for").is_none() && plain.get("notice").is_none());
        assert!(!plain.to_string().contains("Ada"), "{plain}");
        let sends: Vec<Value> = f
            .runner
            .store
            .read(&owner().session_ref().unwrap(), |tx| tx.sends())
            .unwrap();
        let stored = sends
            .iter()
            .find(|send| send["send_id"].as_str().unwrap().contains("\"a\""))
            .unwrap_or_else(|| panic!("no send a: {sends:?}"));
        assert_eq!(stored["marks"], marks, "{stored}");
    }
}

/// The agent's name is part of a send's retry identity, as the whole `speaks_for` member
/// is: a resend under the same `send_id` whose name was changed, added or removed is
/// another send, refused `send_id_reuse` naming `speaks_for` before anything is written,
/// and the identical resend replays the first answer.
#[tokio::test]
async fn a_resend_whose_agent_name_differs_is_another_send() {
    let named = |name: Option<&str>| {
        let mut marks = json!({"notice": true, "speaks_for": {"agent_id": "agent-a"}});
        if let Some(name) = name {
            marks["speaks_for"]["name"] = json!(name);
        }
        marks
    };
    for (first, resent) in [
        (named(Some("Ada")), named(Some("Bea"))),
        (named(None), named(Some("Ada"))),
        (named(Some("Ada")), named(None)),
    ] {
        let f = fixture();
        let answer = f
            .call(
                &owner(),
                "session.send",
                marked("relayed", "r", first.clone()),
            )
            .await
            .unwrap();
        // The turn ends first, so only the resend could change what is written.
        f.handover_finished(&owner().session_ref().unwrap()).await;
        f.host.answer(&f.host.only(), "done");
        f.observe(&owner().session_ref().unwrap()).await;
        f.call(&owner(), "session.head", json!({})).await.unwrap();
        let before = written(&f);
        let refused = f
            .call(
                &owner(),
                "session.send",
                marked("relayed", "r", resent.clone()),
            )
            .await
            .unwrap_err();
        assert_eq!(refused.code, errors::SEND_ID_REUSE, "{resent}: {refused:?}");
        assert_eq!(refused.detail.unwrap()["field"], "speaks_for", "{resent}");
        assert_eq!(written(&f), before, "{resent}");
        let replayed = f
            .call(
                &owner(),
                "session.send",
                marked("relayed", "r", first.clone()),
            )
            .await
            .unwrap();
        assert_eq!(replayed["run_id"], answer["run_id"], "{first}");
    }
}

/// The prompt this module posts so that OpenCode goes on with a turn a restart cut is the
/// module's own message, on a read and for the compaction provider. A person who types the
/// same words keeps them.
#[tokio::test]
async fn the_resume_prompt_is_the_modules_own_notice() {
    use crate::neutral::opencode2::entry;
    let words = crate::runner::store::entry_codec::opencode2::RESUME_PROMPT;
    for typed in [false, true] {
        let f = fixture();
        let prompt = if typed { words } else { "ordinary" };
        f.call(&owner(), "session.send", marked(prompt, "a", json!({})))
            .await
            .unwrap();
        let reference = owner().session_ref().unwrap();
        f.handover_finished(&reference).await;
        f.host.answer(&f.host.only(), "done");
        if !typed {
            f.host
                .push(json!({"id": "msg_resume", "type": "user", "text": words,
                "time": {"created": 5}}));
        }
        f.observe(&reference).await;
        let (facts, plain, history, row) = served(&f, words).await;
        for surface in [&facts, &history, &row] {
            assert_eq!(surface["notice"] == true, !typed, "{surface}");
        }
        let sender = if typed {
            "prefrontal-core"
        } else {
            "thalamus-harness"
        };
        assert_eq!(facts["sender"], sender, "{facts}");
        assert!(plain.get("sender").is_none(), "{plain}");
        let session = f.runner.session(&reference).unwrap().unwrap();
        let known = f
            .runner
            .compaction_known(&reference, &session, &[&facts["message"]])
            .await
            .unwrap();
        let mapped = entry(0, &facts["message"], 1, &known).unwrap().unwrap();
        assert_eq!(
            mapped.notice.map(|notice| notice.sender),
            (!typed).then(|| "thalamus-harness".to_owned())
        );
    }
}

/// What OpenCode writes after an empty reply is the host's text for the compaction provider,
/// unless a sender delivered these words.
#[tokio::test]
async fn opencodes_prompt_after_an_empty_reply_is_the_hosts_text() {
    use crate::neutral::opencode2::entry;
    let words = crate::runner::store::entry_codec::opencode2::NO_VISIBLE_OUTPUT_TEXT;
    let f = fixture();
    f.call(&owner(), "session.send", marked(words, "a", json!({})))
        .await
        .unwrap();
    let reference = owner().session_ref().unwrap();
    f.handover_finished(&reference).await;
    let sent = f
        .host
        .session(|session| session.rows.last().cloned().unwrap());
    f.host.answer(&f.host.only(), "done");
    f.observe(&reference).await;
    let row =
        |id: &str| json!({"id": id, "type": "synthetic", "text": words, "time": {"created": 5}});
    let rows = [row("msg_hosts"), row(sent["id"].as_str().unwrap())];
    let session = f.runner.session(&reference).unwrap().unwrap();
    let known = f
        .runner
        .compaction_known(&reference, &session, &rows[..])
        .await
        .unwrap();
    let marks = rows.map(|row| entry(0, &row, 1, &known).unwrap().unwrap().host_parts);
    let hosts = cortexkit_role_compaction::read::HostPart::new("text");
    assert_eq!(marks, [vec![hosts], Vec::new()]);
}
