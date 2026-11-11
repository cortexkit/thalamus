//! The module takes a Pi session's entries from Pi's own journal: what a hidden reply,
//! a branch move and a module restart each cost, and what is refused.
use super::*;
use crate::runner::store::harness_content::ContentLocator;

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

/// Everything `session.read` serves for the session, read cold from the journal.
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
            .cleans_replies(),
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
