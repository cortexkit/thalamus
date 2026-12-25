//! llm-runner `tag_read`: `session.read {tag, call_key}` answers the entry a part number
//! named in the model request that made a call, as an opted-in read serves it, with the
//! stored part's position. The number's meaning is the one it had when that request was
//! rendered: a later request giving it to another part doesn't change it, and a number
//! the request didn't show, or one never given, is `unknown_tag`. A call key that isn't
//! one of the session's own calls on this runner, including a call an undo removed, is
//! `unknown_call`. Only the session's owner on its own plain route may ask.
//!
//! These tests drive a session on the OpenCode 2 stand-in host and record what the
//! runner records when a request is rendered (each part's number and the request's
//! shown numbers) and when a call reaches it (the call's record), at chosen times.
use super::stand_in::{binding_as, fixture, owner, Fixture};
use super::*;
use crate::neutral::store::CompactionStore;
use crate::neutral::views::{Rendered, Shown};
use store::tool_call_records::{CallState, ToolCallRecord};

/// The number the tests give the person's message's text.
const TAG: u64 = 7;

/// A session whose first send carried the app's `client_message_id`, and the user
/// message that send wrote, as an opted-in read serves it.
struct Seeded {
    f: Fixture,
    reference: String,
    person: Value,
}

impl Seeded {
    fn mid(&self) -> &str {
        self.person["mid"].as_str().unwrap()
    }

    fn numbers(&self) -> CompactionStore {
        CompactionStore::open(self.f.store.clone()).unwrap()
    }

    /// A request rendered at `at`, showing the part numbers `kept` and every number
    /// above `beyond`, as the runner records it when it renders the request.
    fn rendered(&self, at: u64, kept: Vec<u64>, beyond: u64) {
        let numbers = self.numbers();
        let mut stored = numbers.load(&self.reference).unwrap();
        stored.requests.push(Rendered {
            at_ms: at,
            view: None,
            shown: Some(Shown::new(kept, beyond)),
            estimate: None,
        });
        numbers.put(&self.reference, &stored).unwrap();
    }

    /// Number `number` given to part `part` of message `mid` by a request rendered at `at`.
    fn numbered(&self, at: u64, number: u64, mid: &str, part: &str) {
        self.numbers()
            .record_numbers(&self.reference, at, &[(number, mid.into(), part.into())])
            .unwrap();
    }

    /// The call keyed `key` reached the runner at `at`.
    fn called(&self, key: &str, at: u64) {
        let call = key.rsplit('/').next().unwrap();
        let record = ToolCallRecord {
            tool_route: None,
            call_key: key.into(),
            tool_call_id: call.into(),
            incarnation: "incarnation".into(),
            provider: "prefrontal-core".into(),
            tool: "peer_send".into(),
            schema_pin: "pin".into(),
            args_digest: "digest".into(),
            args: None,
            execution_mode: None,
            scope: "{}".into(),
            deadline_at: at + 60_000,
            state: CallState::Dispatched,
            outcome: None,
            provider_key: key.into(),
            dispatches: 1,
            withdrawal: None,
            pre_tool: None,
        };
        self.f
            .runner
            .store
            .write(&self.reference, |tx| tx.record_tool_call(&record, at))
            .unwrap();
    }

    async fn tag_read(&self, binding: &Binding, tag: u64, key: &str) -> Result<Value, Refusal> {
        self.f
            .call(
                binding,
                "session.read",
                json!({"tag": tag, "call_key": key}),
            )
            .await
    }

    async fn tag_history(&self, tag: u64, key: &str) -> Result<Value, Refusal> {
        self.f
            .call(
                &owner(),
                "session.read",
                json!({"tag": tag, "call_key": key, "window": "history"}),
            )
            .await
    }
}

/// The opted-in read of the session's entries.
async fn facts(f: &Fixture) -> Vec<Value> {
    f.call(
        &owner(),
        "session.read",
        json!({"from_ordinal": 1, "include_display_facts": true}),
    )
    .await
    .unwrap()["messages"]
        .as_array()
        .unwrap()
        .clone()
}

/// A session whose owner sent the person's words with the app's id for them, and the
/// model's answer.
async fn seeded() -> Seeded {
    let f = fixture();
    f.call(
        &owner(),
        "session.send",
        json!({"prompt": "the person's words", "send_id": "person",
            "client_message_id": "app-message-7",
            "model": {"provider": "anthropic", "model": "claude-opus-5"}}),
    )
    .await
    .unwrap();
    f.handover_finished(&owner().session_ref().unwrap()).await;
    f.host.answer(&f.host.only(), "noted");
    let person = facts(&f)
        .await
        .into_iter()
        .find(|entry| entry["role"] == "user")
        .expect("the person's message is stored");
    assert_eq!(person["client_message_id"], "app-message-7", "{person}");
    Seeded {
        reference: owner().session_ref().unwrap(),
        f,
        person,
    }
}

fn code(refusal: Result<Value, Refusal>) -> String {
    refusal.expect_err("the tag read was answered").code
}

/// A call made while the person's message was shown under a number resolves that
/// number to the message, as an opted-in read serves it with its display facts
/// (`client_message_id`, `sender`), and the stored position of the numbered part: the
/// citing call is still out and its own message isn't stored yet, the normal case.
#[tokio::test]
async fn a_calls_tag_resolves_to_the_message_its_request_showed() {
    let s = seeded().await;
    s.numbered(1_000, TAG, s.mid(), "text");
    s.rendered(1_000, vec![TAG], TAG);
    s.called("msg_citing/call_1", 1_500);
    let answer = s
        .tag_read(&owner(), TAG, "msg_citing/call_1")
        .await
        .unwrap();
    assert_eq!(answer["entry"], s.person, "{answer}");
    assert_eq!(answer["entry"]["client_message_id"], "app-message-7");
    assert_eq!(answer["entry"]["sender"], "prefrontal-core");
    // A user row's stored parts are its skills, its text, then its files: the text of a
    // row with neither is the first.
    assert_eq!(answer["part"], 0, "{answer}");
    let decoded: cortexkit_role_llm_runner::read::TagReadAnswer =
        serde_json::from_value(answer).unwrap();
    assert_eq!(decoded.entry.mid, s.mid());
}

/// The facts an opted-in read, a display row and a `tag_read` answer serve for message
/// `mid`, and the session's history version, as a reader sees them.
async fn fallback_stage(s: &Seeded, key: &str, mid: &str) -> (Value, Value, Value, Value, u64) {
    let entry = facts(&s.f)
        .await
        .into_iter()
        .find(|entry| entry["mid"] == mid)
        .unwrap();
    let display =
        s.f.call(
            &owner(),
            "session.history",
            json!({"form":"display", "from_mid":mid, "limit":1}),
        )
        .await
        .unwrap();
    let row = display["messages"][0]["row"].clone();
    assert_eq!(display["messages"][0]["mid"], mid, "{display}");
    let marker = s.tag_read(&owner(), TAG, key).await.unwrap();
    // The second number is given only where the session holds a part to give it to.
    let text = s.tag_read(&owner(), TAG + 1, key).await.unwrap_or_default();
    let version = s.f.call(&owner(), "session.head", json!({})).await.unwrap()["history_version"]
        .as_u64()
        .unwrap();
    (entry, row, marker, text, version)
}

/// A stored server fallback reply in a session recorded before the facts were served
/// (its record not marked) is served as before, with no facts, by reads, display rows
/// and `tag_read` alike, and a read raises nothing. The session's next sweep visit raises
/// its history version and marks it in one write: a live subscription opened before that
/// is told its pages are gone (`display_gap`), and from then on all three serve the facts,
/// agreeing with each other, under the raised version. Later visits raise nothing.
#[tokio::test]
async fn server_fallback_markers_agree_with_the_opted_in_entry_on_tag_reads() {
    let s = seeded().await;
    let mid = "msg_boundary";
    let reply = json!({"id":mid, "type":"assistant", "time":{"created":2000,"completed":2001},
        "model":{"providerID":"anthropic","id":"claude-fable-5-2"}, "finish":"stop",
        "content":[
            {"type":"reasoning", "text":"\u{2060}", "native":{"signature":
                "cortexkit-server-fallback-v1:claude-fable-5-2|claude-opus-4-8"}},
            {"type":"text", "text":"Cite these words."}
        ]
    });
    let host = s.f.host.only();
    s.f.host
        .sessions
        .lock()
        .unwrap()
        .get_mut(&host)
        .unwrap()
        .rows
        .push(reply);
    s.f.observe(&s.reference).await;
    s.numbered(3_000, TAG, mid, "0");
    s.numbered(3_000, TAG + 1, mid, "1");
    s.rendered(3_000, vec![TAG, TAG + 1], TAG + 1);
    let key = "msg_citing/call_1";
    s.called(key, 3_500);
    // The fallback declaration is independent of the existing user and synthetic facts.
    s.f.runner.set_host_parts(false);
    s.f.runner.set_server_fallback_display(false);
    let off = s.tag_read(&owner(), TAG + 1, key).await.unwrap();
    assert!(off["entry"].get("model_fallback").is_none(), "{off}");
    assert!(off["entry"].get("host_parts").is_none(), "{off}");

    // As a session recorded before the facts were served.
    s.f.runner
        .store
        .write(&s.reference, |tx| tx.forget_server_fallback_for_test())
        .unwrap();
    s.f.runner.set_server_fallback_display(true);
    let mut live = s.f.runner.subscribe(&owner(), &json!({})).await.unwrap();
    let (entry, row, marker, text, before) = fallback_stage(&s, key, mid).await;
    assert_eq!(text, off, "the facts appeared under a version readers hold");
    assert_eq!(text["entry"], entry);
    assert_eq!(marker["entry"], entry);
    assert!(marker.get("host").is_none(), "{marker}");
    assert!(row.get("model_fallback").is_none(), "{row}");
    assert!(
        row["parts"]
            .as_array()
            .unwrap()
            .iter()
            .all(|part| part.get("host").is_none()),
        "{row}"
    );
    let (_, _, _, _, again) = fallback_stage(&s, key, mid).await;
    assert_eq!(again, before, "a read raises nothing");
    assert!(
        !s.f.runner
            .poll(&mut live)
            .unwrap()
            .iter()
            .any(|frame| frame["event"]["type"] == "display_gap"),
        "nothing changed yet"
    );

    // The session's next sweep visit.
    s.f.runner.serve_found_server_fallback(&s.reference);
    let gap = s.f.runner.poll(&mut live).unwrap();
    assert!(
        gap.iter()
            .any(|frame| frame["event"]["type"] == "display_gap"),
        "a subscriber kept pages served without the facts: {gap:?}"
    );
    let (entry, row, marker, on, after) = fallback_stage(&s, key, mid).await;
    assert_eq!(
        after,
        before + 1,
        "the facts came under the version readers hold"
    );
    assert_eq!(on["entry"], entry);
    assert_eq!(on["part"], 1);
    assert!(on.get("host").is_none());
    assert_eq!(
        on["entry"]["model_fallback"]["answered"],
        "anthropic/claude-opus-4-8"
    );
    assert_eq!(row["model_fallback"], entry["model_fallback"], "{row}");
    assert_eq!(row["parts"][0]["host_code"], "server_fallback", "{row}");
    assert_eq!(marker["part"], 0);
    assert_eq!(marker["entry"], entry);
    assert_eq!(marker["host"], true);
    assert_eq!(marker["host_code"], "server_fallback");
    serde_json::from_value::<cortexkit_role_llm_runner::read::TagReadAnswer>(marker).unwrap();
    // A subscription opened under the raised version follows it.
    let mut follow = s.f.runner.subscribe(&owner(), &json!({})).await.unwrap();
    s.f.runner.serve_found_server_fallback(&s.reference);
    let (_, _, _, _, later) = fallback_stage(&s, key, mid).await;
    s.f.runner.serve_found_server_fallback(&s.reference);
    assert_eq!(later, after, "a marked session is raised once");
    assert!(!s
        .f
        .runner
        .poll(&mut follow)
        .unwrap()
        .iter()
        .any(|frame| frame["event"]["type"] == "display_gap"));

    s.f.runner.set_server_fallback_display(false);
    assert_eq!(s.tag_read(&owner(), TAG + 1, key).await.unwrap(), off);
}

/// A session holding no server fallback reply serves the same bytes whether or not its
/// record is marked, so reads of it never raise its history version or mark it.
#[tokio::test]
async fn a_session_without_a_fallback_reply_is_never_raised_or_marked() {
    let s = seeded().await;
    s.f.runner
        .store
        .write(&s.reference, |tx| tx.forget_server_fallback_for_test())
        .unwrap();
    s.f.runner.set_server_fallback_display(true);
    let reply = facts(&s.f)
        .await
        .into_iter()
        .find(|entry| entry["role"] == "assistant")
        .unwrap();
    let reply_mid = reply["mid"].as_str().unwrap().to_owned();
    assert!(reply.get("model_fallback").is_none(), "{reply}");
    s.numbered(1_000, TAG, &reply_mid, "0");
    s.rendered(1_000, vec![TAG], TAG);
    let key = "msg_citing/call_1";
    s.called(key, 1_500);
    let (_, row, cited, _, before) = fallback_stage(&s, key, &reply_mid).await;
    assert_eq!(cited["entry"], reply);
    assert!(row.get("model_fallback").is_none(), "{row}");
    s.f.runner.serve_found_server_fallback(&s.reference);
    let (_, _, _, _, after) = fallback_stage(&s, key, &reply_mid).await;
    assert_eq!(after, before, "nothing it serves changed");
    assert!(
        !s.f.runner
            .session(&s.reference)
            .unwrap()
            .unwrap()
            .serves_server_fallback,
        "a session found holding no such reply is not marked"
    );
}

/// The mark is one optional member of the session record. The record type takes no
/// `deny_unknown_fields`, as in every earlier build, so a build from before the mark
/// reads a marked record and ignores it, and this build reads a record written before it
/// as unmarked.
#[tokio::test]
async fn a_marked_record_reads_without_the_mark_and_with_members_it_does_not_know() {
    let s = seeded().await;
    let stored = serde_json::to_value(s.f.runner.session(&s.reference).unwrap().unwrap()).unwrap();
    assert_eq!(
        stored["serves_server_fallback"], true,
        "a session first recorded by this build starts marked"
    );
    let mut older = stored.clone();
    older
        .as_object_mut()
        .unwrap()
        .remove("serves_server_fallback");
    let read: SessionRecord = serde_json::from_value(older).unwrap();
    assert!(!read.serves_server_fallback);
    let mut newer = stored;
    newer["a_later_member"] = json!("kept by no one");
    let read: SessionRecord = serde_json::from_value(newer).unwrap();
    assert!(read.serves_server_fallback);
}

/// The meaning is the one the number had when the call's request was rendered: a later
/// request that gives the number to another part (as after an undo of a later message)
/// leaves an earlier call's answer as it was, and a number first shown after the call
/// is unknown to it, before and after it is given out again.
#[tokio::test]
async fn a_later_numbering_never_changes_an_earlier_calls_answer() {
    let s = seeded().await;
    let reply = facts(&s.f)
        .await
        .into_iter()
        .find(|entry| entry["role"] == "assistant")
        .unwrap();
    let reply_mid = reply["mid"].as_str().unwrap().to_owned();
    s.numbered(1_000, TAG, s.mid(), "text");
    s.rendered(1_000, vec![TAG], TAG);
    // The call is in the stored reply, which the next request numbered.
    let key = format!("{reply_mid}/call_1");
    s.called(&key, 1_500);
    s.numbered(2_000, TAG + 1, &reply_mid, "0");
    s.rendered(2_000, vec![TAG, TAG + 1], TAG + 1);
    // A number the call's request never showed, given to a message after the call.
    s.numbered(2_500, TAG + 2, "msg_later", "text");
    assert_eq!(
        code(s.tag_read(&owner(), TAG + 2, &key).await),
        errors::UNKNOWN_TAG
    );
    // The later message is undone and its number given to another part.
    s.numbered(3_000, TAG + 2, "msg_replacement", "text");
    s.rendered(3_000, vec![TAG, TAG + 1, TAG + 2], TAG + 2);
    assert_eq!(
        code(s.tag_read(&owner(), TAG + 2, &key).await),
        errors::UNKNOWN_TAG
    );
    // The call made before the undo still names the person's message under its number,
    // even when a later request gave that number to another part.
    s.numbered(3_500, TAG, "msg_reused", "text");
    let answer = s.tag_read(&owner(), TAG, &key).await.unwrap();
    assert_eq!(answer["entry"], s.person, "{answer}");
}

/// A call an undo removed is no longer one of the session's calls: once its message was
/// numbered and is gone from the session's history, its key is `unknown_call`, even for
/// a number its request showed.
#[tokio::test]
async fn a_call_an_undo_removed_is_unknown() {
    let s = seeded().await;
    s.numbered(1_000, TAG, s.mid(), "text");
    s.rendered(1_000, vec![TAG], TAG);
    s.called("msg_undone/call_1", 1_500);
    // The call's reply was numbered by the next request, then undone: it is not in
    // the session's history.
    s.numbered(2_000, TAG + 1, "msg_undone", "0");
    assert_eq!(
        code(s.tag_read(&owner(), TAG, "msg_undone/call_1").await),
        errors::UNKNOWN_CALL
    );
}

impl Seeded {
    /// The seeded session's one run, as stored.
    fn run(&self) -> RunRecord {
        let runs = self
            .f
            .runner
            .store
            .read(&self.reference, |tx| tx.runs::<RunRecord>())
            .unwrap();
        assert_eq!(runs.len(), 1, "{runs:?}");
        runs.into_iter().next().unwrap()
    }

    /// Intake took in message `mid`, holding call `call`, for the seeded run.
    fn took_in(&self, mid: &str, call: &str) {
        let run = self.run().run_id;
        let record = cortexkit_role_llm_runner::tool_calls::RunToolCall::new(
            call,
            "peer_send",
            json!({}),
            "succeeded",
            2,
        )
        .with_position(0);
        self.f
            .runner
            .store
            .write(&self.reference, |tx| {
                tx.upsert_call(&run, mid, &record).map(|_| ())
            })
            .unwrap();
    }
}

/// A request that goes out without asking the module records no number, so nothing
/// numbers the reply that held the call. The call is still known as removed: intake
/// recorded it for its run, that run has ended, and its message is gone from the
/// session's history. Without that, the number would resolve as if the call were still
/// one of the session's.
#[tokio::test]
async fn a_call_an_undo_removed_is_unknown_when_no_request_numbered_its_reply() {
    let s = seeded().await;
    s.numbered(1_000, TAG, s.mid(), "text");
    s.rendered(1_000, vec![TAG], TAG);
    s.called("msg_undone/call_1", 1_500);
    s.took_in("msg_undone", "call_1");
    assert!(s.run().terminal(), "{:?}", s.run());
    assert_eq!(
        code(s.tag_read(&owner(), TAG, "msg_undone/call_1").await),
        errors::UNKNOWN_CALL
    );
}

/// While the call's run is under way no undo can have removed the call: a reply intake
/// has seen but not stored yet (it is still being written) keeps its call, and the
/// number its request showed resolves.
#[tokio::test]
async fn a_call_of_a_run_under_way_resolves_before_its_reply_is_stored() {
    let s = seeded().await;
    s.numbered(1_000, TAG, s.mid(), "text");
    s.rendered(1_000, vec![TAG], TAG);
    s.called("msg_writing/call_1", 1_500);
    s.took_in("msg_writing", "call_1");
    let mut run = s.run();
    run.state = "active".into();
    run.ended_at = None;
    s.f.runner
        .store
        .write(&s.reference, |tx| tx.put_run(&run.run_id, &run))
        .unwrap();
    let answer = s
        .tag_read(&owner(), TAG, "msg_writing/call_1")
        .await
        .unwrap();
    assert_eq!(answer["entry"], s.person, "{answer}");
}

/// A message a call's request showed, then cut from later requests by a compaction view,
/// still resolves for that call: numbers are kept through cuts. A call made after the
/// cut, whose request didn't show the number, gets `unknown_tag` for it.
#[tokio::test]
async fn a_tag_from_before_a_cut_resolves_for_the_call_that_saw_it() {
    let s = seeded().await;
    s.numbered(1_000, TAG, s.mid(), "text");
    s.rendered(1_000, vec![TAG], TAG);
    s.called("msg_before/call_1", 1_500);
    // Later requests cut the person's message: they show only numbers above it.
    s.rendered(2_000, Vec::new(), TAG + 10);
    s.called("msg_after/call_2", 2_500);
    let answer = s
        .tag_read(&owner(), TAG, "msg_before/call_1")
        .await
        .unwrap();
    assert_eq!(answer["entry"], s.person, "{answer}");
    assert_eq!(
        code(s.tag_read(&owner(), TAG, "msg_after/call_2").await),
        errors::UNKNOWN_TAG
    );
}

#[tokio::test]
async fn tag_read_history_resolves_below_the_citing_requests_cut() {
    let s = seeded().await;
    s.numbered(1_000, TAG, s.mid(), "text");
    s.rendered(1_000, vec![TAG], TAG);
    s.rendered(2_000, Vec::new(), TAG);
    let key = "msg_after/call_cites";
    s.called(key, 2_500);
    let default = s.tag_read(&owner(), TAG, key).await.unwrap_err();
    let explicit =
        s.f.call(
            &owner(),
            "session.read",
            json!({"tag":TAG, "call_key":key, "window":"request"}),
        )
        .await
        .unwrap_err();
    assert_eq!(default.code, errors::UNKNOWN_TAG);
    assert_eq!(
        serde_json::to_value(default).unwrap(),
        serde_json::to_value(explicit).unwrap()
    );
    let answer = s.tag_history(TAG, key).await.unwrap();
    assert_eq!(answer, json!({"entry": s.person, "part": 0}));
}

#[tokio::test]
async fn tag_read_history_does_not_name_a_number_first_assigned_after_render() {
    let s = seeded().await;
    let reply = facts(&s.f)
        .await
        .into_iter()
        .find(|row| row["role"] == "assistant")
        .unwrap();
    let mid = reply["mid"].as_str().unwrap();
    let key = format!("{mid}/call_1");
    s.numbered(1_000, TAG, s.mid(), "text");
    s.rendered(1_000, vec![TAG], TAG);
    s.called(&key, 1_500);
    s.numbered(2_000, TAG + 1, mid, "0");
    let refused = s.tag_history(TAG + 1, &key).await.unwrap_err();
    assert_eq!(refused.code, errors::UNKNOWN_TAG);
    assert_eq!(refused.detail, None);
}

#[tokio::test]
async fn tag_read_history_uses_the_index_for_an_unrecorded_assignment() {
    use store::message_numbers::Stored;

    let s = seeded().await;
    let reply = facts(&s.f)
        .await
        .into_iter()
        .find(|row| row["role"] == "assistant")
        .unwrap();
    let key = format!("{}/call_1", reply["mid"].as_str().unwrap());
    s.called(&key, 1_500);
    let [Stored::Row(Some((1, 1)))] =
        s.f.runner
            .store
            .snapshot(&s.reference, |tx| tx.message_numbers(&[s.mid()]))
            .unwrap()
            .as_slice()
    else {
        panic!("the person has one indexed part");
    };
    let answer = s.tag_history(1, &key).await.unwrap();
    assert_eq!(answer, json!({"entry": s.person, "part": 0}));
    assert_eq!(code(s.tag_history(2, &key).await), errors::UNKNOWN_TAG);
}

#[tokio::test]
async fn tag_read_history_rejects_an_undone_assignment_even_when_reused() {
    let s = seeded().await;
    // The later line no longer holds the first message; a different part now has its tag.
    s.numbered(1_000, TAG, "msg_undone", "text");
    s.rendered(1_000, vec![TAG], TAG);
    s.called("msg_citing/call_before", 1_500);
    s.numbered(2_000, TAG, s.mid(), "text");
    s.rendered(2_000, vec![TAG], TAG);
    s.called("msg_citing/call_after", 2_500);
    assert_eq!(
        code(s.tag_history(TAG, "msg_citing/call_before").await),
        errors::UNKNOWN_TAG
    );
    let answer = s.tag_history(TAG, "msg_citing/call_after").await.unwrap();
    assert_eq!(answer["entry"], s.person);
}

#[tokio::test]
async fn tag_read_history_refuses_source_numbers_after_import_or_transfer() {
    use crate::neutral::views::Moved;
    let s = seeded().await;
    let key = "msg_citing/call_1";
    s.numbered(1_000, TAG, s.mid(), "text");
    s.called(key, 1_500);
    let numbers = s.numbers();
    let mut stored = numbers.load(&s.reference).unwrap();
    std::sync::Arc::make_mut(&mut stored.views).import_tag_floor = Some(TAG);
    numbers.put(&s.reference, &stored).unwrap();
    assert_eq!(code(s.tag_history(TAG, key).await), errors::UNKNOWN_TAG);

    let views = std::sync::Arc::make_mut(&mut stored.views);
    views.import_tag_floor = None;
    views.moved = Some(Moved {
        through: s.mid().to_owned(),
        checkpoint: TAG - 1,
    });
    numbers.put(&s.reference, &stored).unwrap();
    assert_eq!(code(s.tag_history(TAG, key).await), errors::UNKNOWN_TAG);
}

/// `unknown_call` for a key no call of the session has (another session's, or none),
/// and `unknown_tag` for a number this runner never gave a part.
#[tokio::test]
async fn unknown_calls_and_numbers_are_refused_by_name() {
    let s = seeded().await;
    s.numbered(1_000, TAG, s.mid(), "text");
    s.called("msg_citing/call_1", 1_500);
    for key in ["msg_other/call_9", "call_1", "/call_1", "msg_citing/"] {
        assert_eq!(
            code(s.tag_read(&owner(), TAG, key).await),
            errors::UNKNOWN_CALL,
            "{key}"
        );
    }
    // Another session's call, recorded under that session.
    s.f.runner
        .store
        .write("another-session", |tx| {
            tx.record_tool_call(
                &ToolCallRecord {
                    tool_route: None,
                    call_key: "msg_foreign/call_1".into(),
                    tool_call_id: "call_1".into(),
                    incarnation: "incarnation".into(),
                    provider: "prefrontal-core".into(),
                    tool: "peer_send".into(),
                    schema_pin: "pin".into(),
                    args_digest: "digest".into(),
                    args: None,
                    execution_mode: None,
                    scope: "{}".into(),
                    deadline_at: 1,
                    state: CallState::Dispatched,
                    outcome: None,
                    provider_key: "msg_foreign/call_1".into(),
                    dispatches: 1,
                    withdrawal: None,
                    pre_tool: None,
                },
                1_500,
            )
        })
        .unwrap();
    assert_eq!(
        code(s.tag_read(&owner(), TAG, "msg_foreign/call_1").await),
        errors::UNKNOWN_CALL
    );
    for tag in [0, TAG + 1, u64::MAX] {
        assert_eq!(
            code(s.tag_read(&owner(), tag, "msg_citing/call_1").await),
            errors::UNKNOWN_TAG,
            "{tag}"
        );
    }
}

/// Only the session's owner on its own plain route reads a tag: the owner's principal on
/// a route a flow or run carries, a reader the plan lists and the module's own app
/// reader are refused `scope_owner_mismatch`, though each may read the session's pages.
/// The plan here lists the owner's module as a reader too, so its flow- and run-carried
/// routes are admitted to the session's pages and only the tag read's own route check
/// refuses them.
#[tokio::test]
async fn only_the_owner_on_a_plain_route_reads_a_tag() {
    let s = seeded().await;
    s.numbered(1_000, TAG, s.mid(), "text");
    s.called("msg_citing/call_1", 1_500);
    s.f.runner
        .store
        .write(&s.reference, |tx| {
            let mut session: SessionRecord = tx.session()?.unwrap();
            session.readers = Some(vec![
                "aft".into(),
                crate::MODULE_ID.into(),
                "prefrontal-core".into(),
            ]);
            tx.put_session(&session, s.f.runner.now())
        })
        .unwrap();
    let mut carried = Vec::new();
    for (flow_id, run_id) in [(Some("flow-1"), None), (None, Some("run-1"))] {
        let mut binding = owner();
        let attributes = &mut binding.stamp.as_mut().unwrap().attributes;
        attributes.flow_id = flow_id.map(str::to_owned);
        attributes.run_id = run_id.map(str::to_owned);
        carried.push(binding);
    }
    let reader = binding_as("aft");
    let app_reader = binding_as(crate::MODULE_ID);
    for binding in carried.iter().chain([&reader, &app_reader]) {
        s.f.call(binding, "session.read", json!({"from_ordinal": 1}))
            .await
            .expect("a listed reader reads the session's pages");
    }
    for binding in carried.iter().chain([&reader, &app_reader]) {
        assert_eq!(
            code(s.tag_read(binding, TAG, "msg_citing/call_1").await),
            errors::SCOPE_OWNER_MISMATCH,
            "{:?}",
            binding.principal
        );
    }
    s.tag_read(&owner(), TAG, "msg_citing/call_1")
        .await
        .expect("the owner on its plain route reads the tag");
}

/// The selector takes exactly `tag` and `call_key`: any other member, paging and
/// formatting included, is refused naming it, and a missing or malformed member names
/// itself. A runner without the group refuses the selector naming `tag`.
#[tokio::test]
async fn the_selector_is_strict_and_needs_the_group() {
    let s = seeded().await;
    for (params, field) in [
        (json!({"tag": 7}), "call_key"),
        (json!({"call_key": "k"}), "tag"),
        (json!({"tag": -1, "call_key": "k"}), "tag"),
        (json!({"tag": "7", "call_key": "k"}), "tag"),
        (json!({"tag": 7, "call_key": null}), "call_key"),
        (
            json!({"tag": 7, "call_key": "k", "window": "all"}),
            "window",
        ),
        (json!({"tag": 7, "call_key": "k", "window": null}), "window"),
        (
            json!({"tag": 7, "call_key": "k", "from_ordinal": 1}),
            "from_ordinal",
        ),
        (
            json!({"tag": 7, "call_key": "k", "include_display_facts": true}),
            "include_display_facts",
        ),
        (
            json!({"tag": 7, "call_key": "k", "session": "other"}),
            "session",
        ),
    ] {
        let refused =
            s.f.call(&owner(), "session.read", params.clone())
                .await
                .unwrap_err();
        assert_eq!(refused.code, errors::INVALID_PARAMS, "{params}");
        assert_eq!(refused.detail.unwrap()["field"], field, "{params}");
    }
    let mut undeclared = owner();
    undeclared.identity.harness = "undeclared-harness".into();
    let refused =
        s.f.runner
            .tag_read(&undeclared, &json!({"tag": 7, "call_key": "k"}))
            .await
            .unwrap_err();
    assert_eq!(refused.detail.unwrap()["field"], "tag");
}

/// All hosts that number parts declare the group, with the groups it requires, and the
/// contract's own description check accepts them.
#[test]
fn all_three_hosts_declare_tag_read_and_notice_keep() {
    for describe in [describe_opencode2(), describe_pi(), describe_claude_code()] {
        cortexkit_role_llm_runner::describe::check_describe(&describe).unwrap();
        let capabilities: Vec<String> =
            serde_json::from_value(describe["capabilities"].clone()).unwrap();
        for group in [
            groups::TAG_READ,
            groups::TAG_READ_HISTORY,
            groups::NOTICE_KEEP,
            groups::CLIENT_MESSAGE_ID,
        ] {
            assert!(capabilities.iter().any(|c| c == group), "lacks {group}");
        }
    }
}

/// A number no request recorded that lies in a stretch of the session's history whose
/// numbers can't be placed is refused `unknown_tag` with cause `numbers_unknown`: the
/// runner doesn't number the session's entries now to guess which part held it.
#[tokio::test]
async fn a_number_in_a_stretch_of_unknown_numbers_is_refused_by_cause() {
    use crate::runner::store::number_unknown::{Cause, Kind};
    let s = seeded().await;
    s.called("msg_citing/call_1", 1_500);
    let session = s.f.runner.session(&s.reference).unwrap().unwrap();
    let lineage = session.lineage.clone();
    let mid = s.mid().to_owned();
    s.f.runner
        .store
        .write(&s.reference, |tx| {
            let ordinal = tx.entry_ordinal(&lineage, &mid)?.unwrap();
            tx.fix_numbers_unknown(
                &lineage,
                Kind::Down,
                ordinal,
                ordinal,
                0,
                TAG + 5,
                Some(&mid),
                Cause::CountMissed,
            )
        })
        .unwrap()
        .expect("the stretch is fixed");
    let refusal = s
        .tag_read(&owner(), TAG, "msg_citing/call_1")
        .await
        .expect_err("a number of unknown history was answered");
    assert_eq!(refusal.code, errors::UNKNOWN_TAG);
    assert_eq!(
        refusal.detail,
        Some(serde_json::json!({"cause": "numbers_unknown"})),
        "{refusal:?}"
    );
    let history = s.tag_history(TAG, "msg_citing/call_1").await.unwrap_err();
    assert_eq!(history.code, errors::UNKNOWN_TAG);
    assert_eq!(history.detail, refusal.detail);
    // A number above the stretch is refused as before, with no cause.
    let refusal = s
        .tag_read(&owner(), TAG + 6, "msg_citing/call_1")
        .await
        .expect_err("a number never given was answered");
    assert_eq!(refusal.code, errors::UNKNOWN_TAG);
    assert_eq!(refusal.detail, None, "{refusal:?}");
}
