//! The module takes a Pi session's entries from Pi's own journal: what a hidden reply,
//! a branch move and a module restart each cost, and what is refused.
use super::*;
use crate::runner::store::harness_content::ContentLocator;
use crate::StoreAssembly;

#[tokio::test]
async fn a_pi_setup_away_replans_the_same_step_and_confirms_it_once() {
    use crate::neutral::provider::CallError;
    use crate::runner::test_providers::{attach_to_runner, Mc};
    {
        let f = fixture();
        let session = "away-setup";
        let (key, _) = head(&f, session).await;
        let mc = Arc::new(Mc::default());
        attach_to_runner(&f.endpoint.runner, &f.store, &mc);
        let store = crate::runner::store::Store::open(f.store.clone())
            .unwrap()
            .with_high_water(crate::high_water::test_handle(&f.store));
        let mut record = f.endpoint.runner.session(&key).unwrap().unwrap();
        record.compaction = Some(crate::neutral::session::Item {
            provider: "magic-context".into(),
            preset: "head".into(),
            params: Default::default(),
            composition: Default::default(),
        });
        store.write(&key, |tx| tx.put_session(&record, 1)).unwrap();
        pi_writes(&f, &key, &[user("u1", None, "hello")]);
        let method = "compaction.setup";
        mc.failures.lock().unwrap().insert(
            method.into(),
            CallError::Unopened {
                code: "module_warming".into(),
                detail: Value::Null,
            },
        );
        let value = json!({"session_id": session, "protocol_version": 4,
            "request_id": uuid::Uuid::new_v4(), "at_ms": 100, "model": "pi-model"});
        assert_eq!(
            f.endpoint
                .admitted(shim_v4::PI_STEP, value.clone(), None)
                .await,
            (
                StatusCode::SERVICE_UNAVAILABLE,
                json!({"error": "recovering"})
            )
        );
        assert!(f.endpoint.runner.step_refusal(&key).is_none());
        assert!(store
            .read(&key, |tx| tx.request_answer(
                shim_v4::PI_STEP,
                value["request_id"].as_str().unwrap(),
                store.epoch().as_deref(),
                record.plan_identity.as_deref()
            ))
            .unwrap()
            .is_none());
        let renders = f.endpoint.runner.render_seq_for_test(&key);
        mc.failures.lock().unwrap().clear();
        let (status, answer) = f
            .endpoint
            .admitted(shim_v4::PI_STEP, value.clone(), None)
            .await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        assert!(answer.get("plan").is_some(), "{answer}");
        assert_eq!(
            f.endpoint.runner.render_seq_for_test(&key),
            renders,
            "the retry confirmed the same model request twice"
        );
        let calls = mc.calls.lock().unwrap().len();
        assert_eq!(
            f.endpoint.admitted(shim_v4::PI_STEP, value, None).await,
            (status, answer)
        );
        assert_eq!(mc.calls.lock().unwrap().len(), calls);
        assert_eq!(mc.calls_to(method).len(), 1);
    }
}

/// The runner's size estimate decides nothing (compaction contract RD4): a Pi request it
/// estimates far over the model's window goes out with its plan, with no ride and no
/// refusal.
#[tokio::test]
async fn a_pi_request_estimated_over_the_window_goes_out_without_a_ride() {
    use crate::runner::test_providers::{attach_to_runner, Mc};
    let f = fixture();
    let session = "over-window";
    let (key, _) = head(&f, session).await;
    let mc = Arc::new(Mc::default());
    attach_to_runner(&f.endpoint.runner, &f.store, &mc);
    let store = crate::runner::store::Store::open(f.store.clone())
        .unwrap()
        .with_high_water(crate::high_water::test_handle(&f.store));
    let mut record = f.endpoint.runner.session(&key).unwrap().unwrap();
    record.compaction = Some(crate::neutral::session::Item {
        provider: "magic-context".into(),
        preset: "head".into(),
        params: Default::default(),
        composition: Default::default(),
    });
    store.write(&key, |tx| tx.put_session(&record, 1)).unwrap();
    pi_writes(&f, &key, &[user("u1", None, &"many tokens ".repeat(2000))]);
    let value = json!({"session_id": session, "protocol_version": 4,
        "request_id": uuid::Uuid::new_v4(), "at_ms": 100, "model": "pi-model"});
    let (status, answer) = f.endpoint.admitted(shim_v4::PI_STEP, value, None).await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    assert!(answer.get("refused").is_none(), "{answer}");
    assert!(answer.get("plan").is_some(), "{answer}");
    assert!(answer["asks"].get("room_bytes").is_none(), "{answer}");
    assert!(mc.calls_to("compaction.ride").is_empty());
    assert!(f.endpoint.runner.step_refusal(&key).is_none());
}

/// A head `session` on a journal of its own, adopted by core, and core's binding on it.
async fn head(f: &Fixture, session: &str) -> (String, crate::runner::Binding) {
    open_on_journal(f, session).await;
    let core = head_binding(session, "prefrontal-core");
    let plan = head_plan(false, false, false);
    let identity = crate::runner::plan::identity(plan.as_object().unwrap()).unwrap();
    call_as(
        &f.endpoint.runner,
        &core,
        "session.adopt",
        json!({"send_id": format!("adopt:{identity}"), "plan": plan}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("session.adopt refused: {refusal:?}"));
    (reference(session), core)
}

fn journal_file(f: &Fixture, key: &str) -> std::path::PathBuf {
    let record = f.endpoint.runner.session(key).unwrap().unwrap();
    let Some(ContentLocator::Pi { file, .. }) = record.content else {
        panic!("{key} has no journal");
    };
    file
}

/// Pi appends `lines` to the journal, exactly as given: the module isn't told.
fn pi_writes(f: &Fixture, key: &str, lines: &[Value]) {
    let file = journal_file(f, key);
    let mut journal = std::fs::read_to_string(&file).unwrap();
    for line in lines {
        journal.push_str(&format!("{line}\n"));
    }
    std::fs::write(&file, journal).unwrap();
}

fn user(id: &str, parent: Option<&str>, text: &str) -> Value {
    let mut entry = pi_user(id, 0, text);
    entry["parentId"] = json!(parent);
    entry
}

fn reply(id: &str, parent: &str, text: &str) -> Value {
    let mut entry = pi_reply(id, 0);
    entry["parentId"] = json!(parent);
    entry["message"]["content"][0]["text"] = json!(text);
    entry
}

/// The `context_edit` Pi writes to hide `target` (a null replacement).
fn hides(id: &str, parent: &str, target: &str) -> Value {
    json!({"type": "context_edit", "id": id, "parentId": parent, "targetId": target,
        "timestamp": "2026-11-07T10:00:09.000Z", "replacement": null})
}

#[tokio::test]
async fn pi_intake_forgets_the_abort_when_a_branch_leaves_its_reply_behind() {
    use crate::runner::host::{Host, TurnEnding};

    let f = fixture();
    let native = "abort-on-old-branch";
    let (key, _) = head(&f, native).await;
    f.pi.until_busy(Some(false)).await;
    let record = runner(&f).session(&key).unwrap().unwrap();
    let session = SessionId(native.to_owned());
    let ending = || {
        f.endpoint
            .host
            .local_turn_ending(&record.key, &session, &[], Some("u1"))
    };
    let mut abort = pi_aborted("a1", 0);
    abort["parentId"] = json!("u1");
    pi_writes(&f, &key, &[user("u1", None, "prompt"), abort]);
    assert_eq!(ending(), None, "the reply has not been taken in");
    f.endpoint.take_in(&key, false).await.unwrap();
    assert_eq!(ending(), Some(TurnEnding::Interrupted));

    // The new branch shares the prompt but has no assistant reply.
    pi_writes(
        &f,
        &key,
        &[json!({"type":"custom", "customType":"new-branch",
        "id":"forked", "parentId":"u1", "timestamp":"2026-11-07T10:00:09.000Z"})],
    );
    f.endpoint.take_in(&key, false).await.unwrap();
    assert_eq!(line(&f, &key).2, ["u1"]);
    assert_eq!(ending(), None, "the old branch's reply still ended a turn");
}

/// A turn whose Pi died in the middle of a reply goes on in the next Pi, which writes a marker
/// first. While the new reply is being written, the broken-off one must not end the run.
#[tokio::test]
async fn pi_intake_forgets_the_abort_when_the_turn_goes_on_after_it() {
    use crate::runner::host::{Host, TurnEnding};

    let f = fixture();
    let native = "abort-before-restart";
    let (key, _) = head(&f, native).await;
    f.pi.until_busy(Some(false)).await;
    let record = runner(&f).session(&key).unwrap().unwrap();
    let session = SessionId(native.to_owned());
    let ending = || {
        f.endpoint
            .host
            .local_turn_ending(&record.key, &session, &[], Some("u1"))
    };
    let mut abort = pi_aborted("a1", 0);
    abort["parentId"] = json!("u1");
    pi_writes(&f, &key, &[user("u1", None, "prompt"), abort]);
    f.endpoint.take_in(&key, false).await.unwrap();
    assert_eq!(ending(), Some(TurnEnding::Interrupted));

    let marker = json!({"type":"custom_message", "customType":"thalamus_resume", "content":"",
        "display":false, "details":{"trigger":"restart"}, "id":"goes-on", "parentId":"a1",
        "timestamp":"2026-11-07T10:00:09.000Z"});
    pi_writes(&f, &key, &[marker]);
    f.endpoint.take_in(&key, false).await.unwrap();
    assert_eq!(ending(), None, "the broken-off reply still ended the turn");
}

/// The session's line id, its history version, and its entries' ids in order.
fn line(f: &Fixture, key: &str) -> (String, u64, Vec<String>) {
    let record = f.endpoint.runner.session(key).unwrap().unwrap();
    let mids = f
        .endpoint
        .runner
        .entry_runs(key)
        .into_iter()
        .map(|(mid, _)| mid)
        .collect();
    (record.lineage, record.history_version, mids)
}

#[tokio::test]
async fn pi_intake_rechecks_the_journal_without_cutting_a_runner_only_answer() {
    use crate::runner::{request_rides::RUNNER_ENTRY_KEY, store};

    let f = fixture();
    let (key, _) = head(&f, "runner-only-answer").await;
    pi_writes(
        &f,
        &key,
        &[user("u1", None, "first"), reply("a1", "u1", "one")],
    );
    f.endpoint.take_in(&key, false).await.unwrap();

    let session = runner(&f).session(&key).unwrap().unwrap();
    let mid = "thalamus-final-test";
    let mut empty = reply(mid, "a1", "");
    empty["parentId"] = Value::Null;
    empty["message"]["content"] = json!([]);
    empty[RUNNER_ENTRY_KEY] = json!(true);
    let store = store::Store::open(f.store.clone())
        .unwrap()
        .with_high_water(crate::high_water::test_handle(&f.store));
    store
        .write(&key, |tx| {
            tx.ingest_window(
                &session,
                &[store::window::WindowInput {
                    entry: store::transcript::NewEntry {
                        raw: &empty.to_string(),
                        written_at: 1,
                        run_id: None,
                        delivered_as: None,
                        tag_rendered: false,
                    },
                    tags: &[],
                }],
                None,
            )
        })
        .unwrap();
    let before = line(&f, &key);
    assert_eq!(before.2, ["u1", "a1", mid]);

    f.endpoint.intake.forget(&key);
    f.endpoint.take_in(&key, false).await.unwrap();
    assert_eq!(
        line(&f, &key),
        before,
        "Pi's unchanged path must not cut a runner-only suffix"
    );
    assert_eq!(
        runner(&f).line_entry_back(&key, 0).unwrap().as_deref(),
        Some("a1")
    );
    assert_eq!(
        runner(&f).line_entry_back(&key, 1).unwrap().as_deref(),
        Some("u1")
    );

    pi_writes(&f, &key, &[user("u2", Some("a1"), "second")]);
    f.endpoint.take_in(&key, false).await.unwrap();
    assert_eq!(line(&f, &key).2, ["u1", "a1", mid, "u2"]);
    // A real branch move cuts the old host suffix, but not the runner entry before it.
    pi_writes(&f, &key, &[user("u3", Some("a1"), "another second")]);
    f.endpoint.take_in(&key, false).await.unwrap();
    let (lineage, version, mids) = line(&f, &key);
    assert_eq!(lineage, before.0);
    assert_eq!(version, before.1 + 1);
    assert_eq!(mids, ["u1", "a1", mid, "u3"]);
}

/// Everything `session.read` serves for the session, read cold from the journal.
/// A message that joined the turn is in Pi's journal before the next request goes out, but the
/// module may not have read it yet when that request's words come.
#[tokio::test]
async fn a_replys_first_words_wait_for_what_pi_wrote_before_it() {
    let f = fixture();
    let session = "words-in-order";
    let (key, _) = head(&f, session).await;
    let stored = |mid: &str| f.endpoint.runner.message_stored(&key, mid).unwrap();
    let say = |reply: &str, text: &str| {
        let event = json!({"type": "text_delta", "live_id": reply, "part": "0", "delta": text});
        let events = json!({"protocol_version": 4, "request_id": uuid::Uuid::new_v4(),
            "session_id": session, "batch": [{"kind": "display", "event": event}]});
        head_request(&f.endpoint, session, shim_v4::EVENTS, events)
    };
    pi_writes(&f, &key, &[user("u1", None, "hello")]);
    say("live-one", "One").await.unwrap();
    assert!(stored("u1"));
    // While the same reply goes on, nothing is read for it again.
    pi_writes(&f, &key, &[user("u2", Some("u1"), "more")]);
    say("live-one", " more").await.unwrap();
    assert!(!stored("u2"));
    say("live-two", "Two").await.unwrap();
    assert!(stored("u2"));
    // A short reply is in the journal by the time its words come. Their reader has to get them
    // before the reply is stored.
    let short = [user("u3", Some("u2"), "again"), reply("a3", "u3", "Three")];
    pi_writes(&f, &key, &short);
    say("live-three", "Three").await.unwrap();
    assert!(stored("u3") && !stored("a3"));
    f.endpoint.take_in(&key, false).await.unwrap();
    assert!(stored("a3"));
}

async fn served(f: &Fixture, key: &str, core: &crate::runner::Binding) -> String {
    f.endpoint.runner.forget_cached_bodies(key);
    call_as(&f.endpoint.runner, core, "session.read", json!({}))
        .await
        .unwrap_or_else(|refusal| panic!("session.read refused: {refusal:?}"))
        .to_string()
}

/// Pi hides a reply whose stream failed, with a `context_edit` written after the reply was
/// stored. That edit used to cost a rewrite of the session's whole history under a new
/// line. Now the line is cut at the hidden reply and the reply stored again, hidden: the
/// line keeps its id, the entries before it are untouched, and the reply reads empty.
#[tokio::test]
async fn a_reply_hidden_after_it_was_stored_costs_its_own_entry_on_the_same_line() {
    use crate::runner::test_providers::{manage_transcript, transcript_changes};

    let f = fixture();
    let (key, core) = head(&f, "hidden-reply").await;
    pi_writes(
        &f,
        &key,
        &[
            user("u1", None, "first"),
            reply("a1", "u1", "one"),
            user("u2", Some("a1"), "second"),
            reply("a2", "u2", "FAILED-REPLY"),
        ],
    );
    f.endpoint.take_in(&key, false).await.unwrap();
    let (lineage, version, mids) = line(&f, &key);
    assert_eq!(mids, ["u1", "a1", "u2", "a2"]);
    assert!(served(&f, &key, &core).await.contains("FAILED-REPLY"));
    let mc = manage_transcript(&runner(&f), &f.store, &key).await;
    runner(&f).drain_compaction_notices(&key).await;

    pi_writes(
        &f,
        &key,
        &[hides("e1", "a2", "a2"), reply("a3", "e1", "retried")],
    );
    f.endpoint.take_in(&key, false).await.unwrap();
    let (after, raised, mids) = line(&f, &key);
    assert_eq!(
        after, lineage,
        "a hidden reply moved the session to a new line"
    );
    assert_eq!(mids, ["u1", "a1", "u2", "a2", "a3"]);
    assert_eq!(
        raised,
        version + 1,
        "a stored reply changed: readers reload once"
    );
    let text = served(&f, &key, &core).await;
    assert!(
        !text.contains("FAILED-REPLY"),
        "the hidden reply is still served: {text}"
    );
    assert!(
        text.contains("retried") && text.contains("second"),
        "{text}"
    );
    runner(&f).drain_compaction_notices(&key).await;
    assert_eq!(
        transcript_changes(&mc),
        [json!({"event": "transcript_changed", "from_ordinal": 4})]
    );
}

/// A reply and the edit that hides it, read in one go: the reply is stored hidden, and
/// nothing the line held changes, so no reader reloads.
#[tokio::test]
async fn a_reply_hidden_before_it_was_stored_changes_nothing_the_line_held() {
    let f = fixture();
    let (key, core) = head(&f, "hidden-unstored").await;
    pi_writes(&f, &key, &[user("u1", None, "first")]);
    f.endpoint.take_in(&key, false).await.unwrap();
    let (lineage, version, _) = line(&f, &key);
    pi_writes(
        &f,
        &key,
        &[
            reply("a1", "u1", "FAILED-REPLY"),
            hides("e1", "a1", "a1"),
            reply("a2", "e1", "retried"),
        ],
    );
    f.endpoint.take_in(&key, false).await.unwrap();
    assert_eq!(
        line(&f, &key),
        (
            lineage,
            version,
            vec!["u1".into(), "a1".into(), "a2".into()]
        )
    );
    let text = served(&f, &key, &core).await;
    assert!(
        !text.contains("FAILED-REPLY") && text.contains("retried"),
        "{text}"
    );
}

/// Pi's active path moves to another branch (an earlier entry gets a new child). The line
/// is cut after the newest entry both hold, and the new branch's entries follow it; the
/// entries before the fork keep their numbers.
#[tokio::test]
async fn a_branch_move_cuts_the_line_at_the_fork_and_stores_the_new_branch() {
    let f = fixture();
    let (key, core) = head(&f, "branch-move").await;
    pi_writes(
        &f,
        &key,
        &[
            user("u1", None, "first"),
            reply("a1", "u1", "one"),
            user("u2", Some("a1"), "ABANDONED"),
            reply("a2", "u2", "abandoned too"),
        ],
    );
    f.endpoint.take_in(&key, false).await.unwrap();
    let (lineage, _, _) = line(&f, &key);
    pi_writes(
        &f,
        &key,
        &[
            user("u2b", Some("a1"), "other way"),
            reply("a2b", "u2b", "branch reply"),
        ],
    );
    f.endpoint.take_in(&key, false).await.unwrap();
    let (after, _, mids) = line(&f, &key);
    assert_eq!(after, lineage);
    assert_eq!(mids, ["u1", "a1", "u2b", "a2b"]);
    let text = served(&f, &key, &core).await;
    assert!(
        !text.contains("ABANDONED") && text.contains("branch reply"),
        "{text}"
    );
}

/// Pi's active path moves away from an edit but keeps the entry the edit changed: a reply
/// is hidden for a retry, then a new user entry takes that same reply as its parent, which
/// leaves the edit and the retry behind. Pi serves the reply unedited again, and so does
/// the line; moving back onto the retry hides it again.
#[tokio::test]
async fn leaving_an_edit_behind_serves_the_entry_it_changed_unedited_again() {
    let f = fixture();
    let (key, core) = head(&f, "edit-left").await;
    pi_writes(
        &f,
        &key,
        &[user("u1", None, "first"), reply("a1", "u1", "SHARED-REPLY")],
    );
    f.endpoint.take_in(&key, false).await.unwrap();
    pi_writes(
        &f,
        &key,
        &[hides("e1", "a1", "a1"), reply("a1r", "e1", "RETRIED")],
    );
    f.endpoint.take_in(&key, false).await.unwrap();
    let text = served(&f, &key, &core).await;
    assert!(
        !text.contains("SHARED-REPLY") && text.contains("RETRIED"),
        "{text}"
    );

    pi_writes(&f, &key, &[user("u2", Some("a1"), "AFTER-SHARED")]);
    f.endpoint.take_in(&key, false).await.unwrap();
    assert_eq!(line(&f, &key).2, ["u1", "a1", "u2"]);
    let text = served(&f, &key, &core).await;
    assert!(
        text.contains("SHARED-REPLY") && text.contains("AFTER-SHARED") && !text.contains("RETRIED"),
        "the reply is still served as the edit left behind made it: {text}"
    );

    pi_writes(&f, &key, &[user("u3", Some("a1r"), "BACK-ON-RETRY")]);
    f.endpoint.take_in(&key, false).await.unwrap();
    assert_eq!(line(&f, &key).2, ["u1", "a1", "a1r", "u3"]);
    let text = served(&f, &key, &core).await;
    assert!(
        !text.contains("SHARED-REPLY")
            && text.contains("RETRIED")
            && !text.contains("AFTER-SHARED"),
        "{text}"
    );
}

/// An edit left behind by a branch move can change an entry older than the entry the
/// branches share: that older entry is served unedited again, and the entries between it
/// and the fork are kept.
#[tokio::test]
async fn an_edit_left_behind_restores_an_entry_older_than_the_fork() {
    let f = fixture();
    let (key, core) = head(&f, "edit-left-older").await;
    pi_writes(
        &f,
        &key,
        &[
            user("u1", None, "first"),
            reply("a1", "u1", "OLDER-REPLY"),
            user("u2", Some("a1"), "second"),
            reply("a2", "u2", "FORK-REPLY"),
            hides("e1", "a2", "a1"),
            reply("a3", "e1", "ABANDONED"),
        ],
    );
    f.endpoint.take_in(&key, false).await.unwrap();
    let text = served(&f, &key, &core).await;
    assert!(!text.contains("OLDER-REPLY"), "{text}");

    pi_writes(&f, &key, &[user("u3", Some("a2"), "OTHER-WAY")]);
    f.endpoint.take_in(&key, false).await.unwrap();
    assert_eq!(line(&f, &key).2, ["u1", "a1", "u2", "a2", "u3"]);
    let text = served(&f, &key, &core).await;
    assert!(
        text.contains("OLDER-REPLY")
            && text.contains("FORK-REPLY")
            && text.contains("OTHER-WAY")
            && !text.contains("ABANDONED"),
        "{text}"
    );
}

/// A module that was down while Pi wrote catches up from the journal at the next attach:
/// the new entries are stored after the ones the line holds, and nothing it held changes.
#[tokio::test]
async fn an_attach_catches_up_from_the_journal_without_touching_what_the_line_holds() {
    let f = fixture();
    let (key, _) = head(&f, "catch-up").await;
    pi_writes(
        &f,
        &key,
        &[user("u1", None, "first"), reply("a1", "u1", "one")],
    );
    f.endpoint.take_in(&key, false).await.unwrap();
    let (lineage, version, _) = line(&f, &key);
    // Pi goes on writing; the module's reader starts afresh, as after a restart.
    pi_writes(
        &f,
        &key,
        &[user("u2", Some("a1"), "second"), reply("a2", "u2", "two")],
    );
    f.endpoint.intake.forget(&key);
    f.endpoint.take_in(&key, false).await.unwrap();
    assert_eq!(
        line(&f, &key),
        (
            lineage,
            version,
            vec!["u1".into(), "a1".into(), "u2".into(), "a2".into()]
        )
    );
}

/// An edit Pi wrote while the module was down, to a reply the line already holds: the
/// first read after the attach checks the line's newest entries against the journal and
/// stores the reply as the journal now serves it.
#[tokio::test]
async fn an_edit_written_while_the_module_was_down_is_taken_at_the_next_attach() {
    let f = fixture();
    let (key, core) = head(&f, "missed-edit").await;
    pi_writes(
        &f,
        &key,
        &[user("u1", None, "first"), reply("a1", "u1", "FAILED-REPLY")],
    );
    f.endpoint.take_in(&key, false).await.unwrap();
    pi_writes(
        &f,
        &key,
        &[hides("e1", "a1", "a1"), reply("a2", "e1", "retried")],
    );
    f.endpoint.intake.forget(&key);
    f.endpoint.take_in(&key, false).await.unwrap();
    let (_, _, mids) = line(&f, &key);
    assert_eq!(mids, ["u1", "a1", "a2"]);
    let text = served(&f, &key, &core).await;
    assert!(
        !text.contains("FAILED-REPLY") && text.contains("retried"),
        "{text}"
    );
}

/// The line is a turn ahead of Pi's journal, as after a restore that brought back a store
/// newer than the session file: Pi's active path ends a turn earlier and goes on with a
/// new prompt. The line is cut back to the entries the journal holds and the new prompt
/// follows them, numbered as the removed turn was.
#[tokio::test]
async fn a_line_a_turn_ahead_of_the_journal_is_cut_back_to_the_journals_path() {
    let f = fixture();
    let (key, core) = head(&f, "line-ahead").await;
    let kept = [user("u1", None, "first"), reply("a1", "u1", "one")];
    pi_writes(&f, &key, &kept);
    pi_writes(
        &f,
        &key,
        &[
            user("u2", Some("a1"), "LOST-TURN"),
            reply("a2", "u2", "lost too"),
        ],
    );
    f.endpoint.take_in(&key, false).await.unwrap();
    let (lineage, version, _) = line(&f, &key);
    // Pi's session file as it stands now: the second turn is gone, a new prompt follows.
    let file = journal_file(&f, &key);
    let header = std::fs::read_to_string(&file)
        .unwrap()
        .lines()
        .next()
        .unwrap()
        .to_owned();
    std::fs::write(
        &file,
        format!(
            "{header}\n{}\n{}\n{}\n",
            kept[0],
            kept[1],
            user("n2", Some("a1"), "the second turn again")
        ),
    )
    .unwrap();
    f.endpoint.intake.forget(&key);
    f.endpoint.take_in(&key, false).await.unwrap();
    assert_eq!(
        line(&f, &key),
        (
            lineage,
            version + 1,
            vec!["u1".into(), "a1".into(), "n2".into()]
        )
    );
    let text = served(&f, &key, &core).await;
    assert!(
        !text.contains("LOST-TURN") && text.contains("the second turn again"),
        "{text}"
    );
}

/// A journal that holds none of the line's entries is not this session's history: the
/// read is refused and the line stays as it is, never replaced by the file.
#[tokio::test]
async fn a_journal_that_shares_no_entry_with_the_line_is_refused() {
    let f = fixture();
    let (key, core) = head(&f, "diverged").await;
    pi_writes(
        &f,
        &key,
        &[user("u1", None, "first"), reply("a1", "u1", "KEPT")],
    );
    f.endpoint.take_in(&key, false).await.unwrap();
    let before = line(&f, &key);
    // Another history under the same session header.
    let file = journal_file(&f, &key);
    let header = std::fs::read_to_string(&file)
        .unwrap()
        .lines()
        .next()
        .unwrap()
        .to_owned();
    std::fs::write(
        &file,
        format!(
            "{header}\n{}\n{}\n",
            user("x1", None, "someone else's"),
            reply("y1", "x1", "history")
        ),
    )
    .unwrap();
    f.endpoint.intake.forget(&key);
    assert_eq!(
        f.endpoint.take_in(&key, false).await,
        Err("journal_diverged")
    );
    assert_eq!(line(&f, &key), before);
    // The line's own entries are gone from the file, so their bodies can't be read; the
    // index, which is what a wrong replacement would have destroyed, is intact.
    let _ = core;
}

/// A long catch-up is stored in bounded writes, so one session's history never holds the
/// store's writer for the length of the whole history.
#[tokio::test]
async fn a_long_catch_up_is_stored_in_bounded_writes() {
    let f = fixture();
    let (key, _) = head(&f, "long-catch-up").await;
    let mut lines = Vec::new();
    let mut parent: Option<String> = None;
    for turn in 0..300 {
        let (u, a) = (format!("u{turn}"), format!("a{turn}"));
        lines.push(user(&u, parent.as_deref(), "ask"));
        lines.push(reply(&a, &u, "answer"));
        parent = Some(a);
    }
    pi_writes(&f, &key, &lines);
    let writes = || f.endpoint.intake.writes.load(Ordering::Relaxed);
    let before = writes();
    f.endpoint.take_in(&key, false).await.unwrap();
    let (_, _, mids) = line(&f, &key);
    assert_eq!(mids.len(), 600);
    assert_eq!(mids.last().map(String::as_str), Some("a299"));
    assert_eq!(writes() - before, 3, "600 entries, 200 a write");
}

async fn replay_a_long_replacement(stop: bool) {
    use crate::runner::store::{
        self,
        window::{CutHead, WindowCut},
    };

    let f = fixture();
    let (key, _) = head(&f, "bounded-replacement").await;
    // Finish the catch-up that attach scheduled before simulating an interruption.
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
    while Arc::strong_count(&f.endpoint) > 1 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "attach catch-up is still running"
        );
        tokio::task::yield_now().await;
    }
    let mut entries = Vec::new();
    let mut parent: Option<String> = None;
    for turn in 0..300 {
        let (u, a) = (format!("u{turn}"), format!("a{turn}"));
        entries.push(user(&u, parent.as_deref(), "ask"));
        entries.push(reply(&a, &u, "answer"));
        parent = Some(a);
    }
    pi_writes(&f, &key, &entries);
    f.endpoint.take_in(&key, false).await.unwrap();
    let store = store::Store::open(f.store.clone())
        .unwrap()
        .with_high_water(crate::high_water::test_handle(&f.store));
    let runner = runner(&f);
    let record = runner.session(&key).unwrap().unwrap();
    let late = user("late", Some("a299"), "old user in the last batch");
    pi_writes(&f, &key, &[late.clone(), hides("mask", "late", "a0")]);
    store
        .write(&key, |tx| {
            tx.ingest_window(
                &record,
                &[store::window::WindowInput {
                    entry: store::transcript::NewEntry {
                        raw: &late.to_string(),
                        written_at: 42,
                        run_id: Some("old-run"),
                        delivered_as: Some("turn"),
                        tag_rendered: false,
                    },
                    tags: &[],
                }],
                None,
            )?;
            let catalog = tx.entry_catalog(&record.lineage)?;
            tx.set_window_cut(
                &record.lineage,
                Some(&WindowCut {
                    first_ordinal: catalog.first_ordinal,
                    mid: "marker".into(),
                    summary_mid: "summary".into(),
                    first_mid: "u0".into(),
                    digest: "cut".into(),
                    marker_written_at: None,
                    head: Some(CutHead {
                        mid: "head".into(),
                        digest: "head".into(),
                        written_at: 1,
                        lineage: record.lineage.clone(),
                        through_ordinal: catalog.first_ordinal + 20,
                        checkpoint: 1,
                    }),
                }),
            )
        })
        .unwrap();
    let facts = |endpoint: &Endpoint| {
        let rows = endpoint.runner.stored_entry_index(&key).unwrap();
        let late = rows.iter().find(|row| row.mid == "late").unwrap();
        (
            late.written_at,
            late.run_id.clone(),
            late.delivered_as.clone(),
        )
    };
    let old_facts = facts(&f.endpoint);
    assert_eq!(old_facts, (42, Some("old-run".into()), Some("turn".into())));
    let writes = || f.endpoint.intake.writes.load(Ordering::Relaxed);
    let before = writes();
    let request = "read-after-early-edit";
    if stop {
        f.endpoint
            .intake
            .stop_after_write
            .store(before + 1, Ordering::Relaxed);
        assert_eq!(
            f.endpoint.take_in_for(&key, true, Some(request)).await,
            Err("intake_stopped_for_test")
        );
        let (replacement, version, prefix) = line(&f, &key);
        assert_eq!(
            prefix.len(),
            201,
            "the kept row and one batch, not the entire suffix"
        );
        assert_ne!(replacement, record.lineage);
        assert_eq!(version, record.history_version + 1);
        let step = |store: &store::Store| {
            store.snapshot(&key, |tx| tx.transport()).unwrap().1["last_step"].clone()
        };
        assert_ne!(
            step(&store)["request_id"],
            request,
            "not yet through the whole journal"
        );
        // Drop the old instance and reopen its store without the read cursor or
        // removed-entry facts.
        drop((store, runner));
        let f = reopened(f).await;
        let store = store::Store::open(f.store.clone())
            .unwrap()
            .with_high_water(crate::high_water::test_handle(&f.store));
        let next = f.endpoint;
        next.take_in_for(&key, true, Some(request)).await.unwrap();
        let after = next.runner.session(&key).unwrap().unwrap();
        assert_eq!(
            (after.lineage, after.history_version),
            (replacement, version)
        );
        assert_eq!(next.runner.stored_entry_index(&key).unwrap().len(), 601);
        assert_eq!(step(&store)["request_id"], request);
        assert_eq!(step(&store)["included_through_mid"], "late");
    } else {
        f.endpoint
            .take_in_for(&key, true, Some(request))
            .await
            .unwrap();
        assert_eq!(writes() - before, 3);
        let (replacement, version, ids) = line(&f, &key);
        assert_ne!(replacement, record.lineage);
        assert_eq!(version, record.history_version + 1);
        assert_eq!(ids.len(), 601);
        assert_eq!(
            facts(&f.endpoint),
            old_facts,
            "late replay must preserve removed-entry facts"
        );
    }
}

#[tokio::test]
async fn a_three_batch_replacement_preserves_late_removed_entry_facts() {
    replay_a_long_replacement(false).await;
}

#[tokio::test]
async fn a_replacement_resumes_after_one_batch_without_replacing_again() {
    replay_a_long_replacement(true).await;
}

/// A session under a compaction provider stores each reply without the tag number the
/// model echoed at its start, so the stored body differs from the journal's line. The
/// check a first read makes of the line's newest entries compares them as stored: an
/// unchanged journal changes nothing. Compared with the journal's raw line instead, every
/// tagged reply looked edited, and each attach cut the line and stored it again.
#[tokio::test]
async fn an_attach_finds_a_cleaned_reply_unchanged() {
    use crate::runner::test_providers::{attach_to_runner, Mc};
    let f = fixture();
    f.source.compaction.store(true, Ordering::SeqCst);
    let mc = Arc::new(Mc::default());
    attach_to_runner(&f.endpoint.runner, &f.store, &mc);
    let session = "cleaned-reply";
    open_on_journal(&f, session).await;
    let key = reference(session);
    assert!(
        f.endpoint
            .runner
            .session(&key)
            .unwrap()
            .unwrap()
            .replies()
            .is_cleaned(),
        "the session must store its replies cleaned for this to test anything"
    );
    pi_writes(
        &f,
        &key,
        &[
            user("u1", None, "first"),
            reply("a1", "u1", "§2§ the answer"),
            user("u2", Some("a1"), "second"),
            reply("a2", "u2", "§4§ another"),
        ],
    );
    f.endpoint.take_in(&key, false).await.unwrap();
    let before = line(&f, &key);
    assert_eq!(before.2, ["u1", "a1", "u2", "a2"]);
    // A reader starting afresh, as after an attach, checks the line's newest entries.
    f.endpoint.intake.forget(&key);
    f.endpoint.take_in(&key, false).await.unwrap();
    assert_eq!(
        line(&f, &key),
        before,
        "an unchanged journal changed the line"
    );
}

/// Real Pi 1.5.0 under a compaction provider, on a session file holding a `bash` call no
/// result row answers, a user message after it: a turn cut short before its call ran.
/// Pi sends the model `No result provided` as that call's error result, so the provider
/// is served the call the same way, an error and not a running call, and a view cutting
/// through it is accepted: a running call could never be cut, and the session's history
/// before it would stay uncompacted for good.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN) and python3"]
async fn real_pi_a_call_closed_without_a_result_is_served_as_an_error_and_can_be_cut() {
    use crate::runner::test_providers::{attach_to_runner, Mc};
    use cortexkit_role_compaction::read::Role;
    use cortexkit_role_compaction::view::{Edit, EditOp, InsertAt, InsertedMessage, View};
    let f = fixture();
    f.source.compaction.store(true, Ordering::SeqCst);
    let mc = Arc::new(Mc::default());
    attach_to_runner(&f.endpoint.runner, &f.store, &mc);
    let mut pi = start_real_pi(&f).await;
    let session = pi.session.clone();
    let runner = f.endpoint.runner.clone();
    let core = head_binding(&session, "prefrontal-core");
    let plan = head_plan(true, false, false);
    let identity = crate::runner::plan::identity(plan.as_object().unwrap()).unwrap();
    call_as(
        &runner,
        &core,
        "session.adopt",
        json!({"send_id": format!("adopt:{identity}"), "plan": plan}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("session.adopt refused: {refusal:?}"));
    core_turn(&runner, &core, &mut pi, "t1", "FIRST_TURN Say hello.").await;

    // Pi stops, and its file gains a step that called `bash` and a prompt after it, with
    // no result row between them, as Pi leaves a turn cut short before its call ran.
    let file = session_file(pi.root.path());
    let cwd = pi.root.path().join("work");
    pi.stop().await;
    let journal = std::fs::read_to_string(&file).unwrap();
    let rows: Vec<Value> = journal
        .lines()
        .filter_map(|line| serde_json::from_str(line).ok())
        .collect();
    let last = rows.last().unwrap()["id"].as_str().unwrap().to_owned();
    let mut asked = rows
        .iter()
        .rfind(|row| row["message"]["role"] == "assistant")
        .expect("the first turn's reply")
        .clone();
    asked["id"] = json!("closedcall1");
    asked["parentId"] = json!(last);
    asked["message"]["stopReason"] = json!("toolUse");
    asked["message"]["content"] = json!([{"type": "toolCall", "id": "call_closed",
        "name": "bash", "arguments": {"command": "echo NEVER_RAN"}}]);
    let mut prompt = rows
        .iter()
        .find(|row| row["message"]["role"] == "user")
        .expect("the first turn's prompt")
        .clone();
    prompt["id"] = json!("closedcall2");
    prompt["parentId"] = json!("closedcall1");
    prompt["message"]["content"] = json!([{"type": "text", "text": "CLOSING_PROMPT go on"}]);
    std::fs::write(&file, format!("{journal}{asked}\n{prompt}\n")).unwrap();

    let resume = vec!["--session".into(), file.clone().into_os_string()];
    let mut pi = start_real_pi_in(&f, &resume, Some(&cwd)).await;
    assert_eq!(pi.session, session, "Pi resumed another session");
    core_turn(&runner, &core, &mut pi, "t3", "THIRD_TURN Say more.").await;
    let request = captures(pi.port)
        .iter()
        .rfind(|request| {
            request["body"]["messages"]
                .to_string()
                .contains("THIRD_TURN")
        })
        .unwrap_or_else(|| panic!("no request carried THIRD_TURN"))["body"]["messages"]
        .to_string();
    assert!(
        request.contains("NEVER_RAN") && request.contains("No result provided"),
        "Pi didn't answer the call itself: {request}"
    );

    let mut provider = core.clone();
    provider.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "magic-context".into(),
    });
    provider.role_versions = Some(std::collections::BTreeMap::from([(
        "compaction-runner".to_owned(),
        "v1".to_owned(),
    )]));
    let page = call_as(
        &runner,
        &provider,
        "session.entries",
        json!({"select": {"by": "after"}, "detail": "full"}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("session.entries refused: {refusal:?}"));
    let entries = page["entries"]
        .as_array()
        .unwrap_or_else(|| panic!("{page}"));
    let closed = entries
        .iter()
        .find(|entry| entry["mid"] == "closedcall1")
        .unwrap_or_else(|| panic!("the call's step isn't served: {page}"));
    assert!(closed.to_string().contains("NEVER_RAN"), "{closed}");
    let tool = closed["parts"][0].clone();
    let state = serde_json::to_string(&tool).unwrap();
    assert!(
        state.contains("\"error\"") && state.contains("No result provided"),
        "the call isn't served as Pi's error: {state}"
    );

    // The provider cuts through the closing prompt, the call before it included.
    let view = View::seal(
        1,
        vec![
            Edit::new(
                1,
                EditOp::Insert {
                    at: InsertAt::Start,
                    message: InsertedMessage::new(
                        "head",
                        Role::User,
                        vec!["SUMMARY_MARKER of the cut turns.".into()],
                    ),
                },
            ),
            Edit::new(
                1,
                EditOp::Cut {
                    through: "closedcall2".into(),
                },
            ),
        ],
    );
    let accepted = call_as(
        &runner,
        &provider,
        "session.apply_view",
        json!({"view": view}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("session.apply_view refused: {refusal:?}"));
    assert_eq!(accepted["answer"], "accepted", "{accepted}");
    core_turn(&runner, &core, &mut pi, "t4", "FOURTH_TURN Say it again.").await;
    let request = captures(pi.port)
        .iter()
        .rfind(|request| {
            request["body"]["messages"]
                .to_string()
                .contains("FOURTH_TURN")
        })
        .unwrap_or_else(|| panic!("no request carried FOURTH_TURN"))["body"]["messages"]
        .to_string();
    assert!(request.contains("SUMMARY_MARKER"), "{request}");
    for cut in ["FIRST_TURN", "NEVER_RAN", "CLOSING_PROMPT"] {
        assert!(
            !request.contains(cut),
            "{cut} reached the model past the cut: {request}"
        );
    }
}

/// An extension aborts the first tool's pre-call hook. Neither tool runs, but Pi
/// stores the error results for both, and the next request replays them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN) and python3"]
async fn real_pi_an_aborted_tool_batch_keeps_every_error_result() {
    use crate::runner::test_providers::{attach_to_runner, Mc};
    let f = fixture();
    f.source.compaction.store(true, Ordering::SeqCst);
    let mc = Arc::new(Mc::default());
    attach_to_runner(&f.endpoint.runner, &f.store, &mc);
    let extra = tempfile::tempdir().unwrap();
    let abort = extra.path().join("abort.mjs");
    std::fs::write(
        &abort,
        r#"export default function(pi) {
  pi.on("tool_call", (event, ctx) => {
    if (event.toolCallId === "call_batch_first") ctx.abort();
    if (event.toolCallId === "call_batch_second") return { block: true, reason: "second hook ran" };
  });
}
"#,
    )
    .unwrap();
    let pi = start_real_pi_with(&f, &["--extension".into(), abort.into()]).await;
    let runner = runner(&f);
    let core = head_binding(&pi.session, "prefrontal-core");
    let plan = head_plan(true, false, false);
    let identity = crate::runner::plan::identity(plan.as_object().unwrap()).unwrap();
    call_as(
        &runner,
        &core,
        "session.adopt",
        json!({"send_id": format!("adopt:{identity}"), "plan": plan}),
    )
    .await
    .unwrap();

    let turn = went_out(
        &runner,
        &core,
        &json!({"send_id": "batch", "prompt": "ABORT_TOOL_BATCH"}),
    )
    .await;
    let status = run_end(&runner, &core, &turn["run_id"]).await;
    assert_eq!(status["final_step_finish_reason"], "aborted", "{status}");
    let calls = ["call_batch_first", "call_batch_second"];
    let rows: Vec<Value> = std::fs::read_to_string(session_file(pi.root.path()))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let result_rows: Vec<_> = rows
        .iter()
        .filter(|row| row["message"]["role"] == "toolResult")
        .collect();
    let stored_ids: Vec<_> = result_rows
        .iter()
        .map(|row| row["message"]["toolCallId"].as_str().unwrap())
        .collect();
    assert_eq!(stored_ids, calls, "Pi left calls without stored results");
    assert!(result_rows
        .iter()
        .all(|row| row["message"]["isError"] == true
            && row["message"]["content"][0]["text"] == "Operation aborted"));
    assert!(!provider(&f)
        .requests
        .lock()
        .unwrap()
        .iter()
        .any(|(_, body)| body["name"] == "bash"));

    let next = went_out(
        &runner,
        &core,
        &json!({"send_id": "after-batch", "prompt": "AFTER_BATCH_ABORT"}),
    )
    .await;
    assert_eq!(
        run_end(&runner, &core, &next["run_id"]).await["state"],
        "completed"
    );
    let captures = captures(pi.port);
    let messages = captures
        .iter()
        .filter_map(|capture| capture["body"]["messages"].as_array())
        .find(|messages| {
            messages
                .iter()
                .any(|entry| entry["content"].to_string().contains("AFTER_BATCH_ABORT"))
        })
        .unwrap();
    let replayed: Vec<_> = messages
        .iter()
        .filter(|entry| entry["role"] == "tool")
        .map(|entry| {
            (
                entry["tool_call_id"].as_str().unwrap(),
                entry["content"].as_str().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        replayed,
        [
            (calls[0], "§2§ Operation aborted"),
            (calls[1], "§3§ Operation aborted"),
        ],
        "{messages:?}"
    );

    let mut provider = core.clone();
    provider.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "magic-context".into(),
    });
    provider.role_versions = Some(std::collections::BTreeMap::from([(
        "compaction-runner".into(),
        "v1".into(),
    )]));
    let page = call_as(
        &runner,
        &provider,
        "session.entries",
        json!({"select": {"by": "after"}, "detail": "full"}),
    )
    .await
    .unwrap();
    let entries = page["entries"].as_array().unwrap();
    let reply = entries
        .iter()
        .find(|entry| {
            calls
                .iter()
                .all(|id| entry["parts"].to_string().contains(id))
        })
        .expect("both calls are in the same reply");
    let reply_ordinal = reply["ordinal"].as_u64().unwrap();
    for (i, row) in result_rows.iter().enumerate() {
        let entry = entries
            .iter()
            .find(|entry| entry["mid"] == row["id"])
            .unwrap_or_else(|| panic!("missing result entry {row}: {page}"));
        assert_eq!(entry["ordinal"], reply_ordinal + 1 + i as u64, "{entry}");
        assert_eq!(entry["parts"], json!([]), "{entry}");
    }
    let parts = reply["parts"].as_array().unwrap();
    assert_eq!(parts.len(), 2, "{reply}");
    for part in parts {
        let part = part.to_string();
        assert!(
            part.contains("\"error\"") && part.contains("Operation aborted"),
            "{part}"
        );
    }
}

/// A step's confirmation names its model request. A retry of the same request (its first
/// attempt committed, and the module stopped before keeping its answer) records nothing
/// again, while a new request over the same entries, or a confirmation that names no
/// request, is counted as a render of its own.
#[tokio::test]
async fn a_step_confirmation_is_recorded_once_per_model_request() {
    let f = fixture();
    let (key, _) = head(&f, "confirmed-once").await;
    pi_writes(&f, &key, &[user("u1", None, "first")]);
    f.endpoint.take_in(&key, false).await.unwrap();
    let renders = || f.endpoint.runner.render_seq_for_test(&key);
    let before = renders();
    f.endpoint
        .take_in_for(&key, true, Some("request-1"))
        .await
        .unwrap();
    assert_eq!(
        renders(),
        before + 1,
        "a request's confirmation wasn't counted"
    );
    f.endpoint
        .take_in_for(&key, true, Some("request-1"))
        .await
        .unwrap();
    assert_eq!(
        renders(),
        before + 1,
        "a retry of the same request was counted again"
    );
    f.endpoint
        .take_in_for(&key, true, Some("request-2"))
        .await
        .unwrap();
    assert_eq!(
        renders(),
        before + 2,
        "a new request over the same entries wasn't counted"
    );
    f.endpoint.take_in_for(&key, true, None).await.unwrap();
    f.endpoint.take_in_for(&key, true, None).await.unwrap();
    assert_eq!(
        renders(),
        before + 4,
        "a confirmation that names no request wasn't counted each time"
    );
    // An entry Pi wrote between a request's first attempt and its retry makes the retry's
    // confirmation a different one, recorded.
    pi_writes(&f, &key, &[reply("a1", "u1", "one")]);
    f.endpoint
        .take_in_for(&key, true, Some("request-2"))
        .await
        .unwrap();
    assert_eq!(
        renders(),
        before + 5,
        "a confirmation through a new entry wasn't counted"
    );
}
