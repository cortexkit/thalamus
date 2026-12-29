//! A `session.entries` read that needs entries from before the session's window is
//! answered from just those entries, read from the host one at a time, with the same
//! bytes reading the whole transcript gives: for every selector, on OpenCode 2's rows,
//! Pi's and Claude Code's, with the facts an entry takes from beside its own message among
//! them (the module's send that delivered a prompt, the view a reply was written under, a
//! send delivered with a tool's result, a tool result Pi or Claude Code stores in a message
//! after its call) and the part numbers earlier requests recorded.
//!
//! Two reads come first, since a provider makes both whenever it sets a session up, so a
//! module restart makes them on every session at once: the newest summary's end, the
//! message the view's cut names, and a page from that message on. Each reads that one
//! message beside the window the call reads anyway.
use crate::RunnerAssembly;

use cortexkit_role_compaction::read::{Detail, Entry, ReadRequest, Select};
use serde_json::{json, Value};

use super::rig::{mid, surface, Rig, Shape};

/// The params of a read selecting `select`, in full detail unless `compact`, within
/// `max_bytes` when given.
fn params(select: Select, compact: bool, max_bytes: Option<u64>) -> Value {
    let detail = if compact {
        Detail::Compact
    } else {
        Detail::Full
    };
    let request = ReadRequest::new(select, detail);
    let request = match max_bytes {
        Some(max) => request.with_max_bytes(max),
        None => request,
    };
    serde_json::to_value(request).unwrap()
}

fn mids(mids: &[&str]) -> Select {
    Select::Mids {
        mids: mids.iter().map(|mid| (*mid).to_owned()).collect(),
    }
}

fn after(after_ordinal: Option<u64>, limit: Option<u64>) -> Select {
    Select::After {
        after_ordinal,
        limit,
    }
}

/// The answer the whole transcript gives `params`: how the runner answered every read
/// the window couldn't before it read only what a read needs.
async fn whole(rig: &Rig, params: &Value) -> Value {
    let session = rig.runner.session(&rig.key).unwrap().unwrap();
    let facts = rig
        .runner
        .compaction_facts(&session)
        .await
        .unwrap()
        .unwrap();
    let (_, entries, _) = rig
        .runner
        .whole_transcript(&rig.key, &session)
        .await
        .unwrap();
    rig.compaction()
        .sessions
        .serve(
            &rig.key,
            &facts,
            &facts.provider,
            "session.entries",
            params.clone(),
            &entries,
            None,
        )
        .await
        .unwrap()
        .expect("the whole transcript answers every read")
}

/// The runner's answer to `params`, which reads nothing of the whole transcript, and how
/// many messages it read one at a time.
async fn served(rig: &Rig, params: &Value) -> (Value, usize) {
    let (whole_before, _, messages_before) = rig.host.reads();
    let answer = rig
        .runner
        .compaction_serve(&rig.provider, "session.entries", params.clone())
        .await
        .unwrap_or_else(|refusal| panic!("{params} refused: {refusal:?}"));
    let (whole_after, _, messages_after) = rig.host.reads();
    if whole_after != whole_before {
        let why = why_whole(rig, params).await;
        panic!("{params} read the whole transcript: {why:?}");
    }
    (answer, messages_after - messages_before)
}

/// Why reading only the entries `params` needs before the window can't answer it, when
/// it can't: the reason the runner logs as it reads the whole transcript instead.
async fn why_whole(rig: &Rig, params: &Value) -> Option<&'static str> {
    let session = rig.runner.session(&rig.key).unwrap().unwrap();
    let (rows, entries, base) = rig
        .runner
        .compaction_transcript_as(&rig.key, &session, super::Read::Window(None))
        .await
        .unwrap();
    let base = base.expect("the session reads a window");
    let window = super::before::Window {
        entries: &entries,
        rows: &rows,
        base: &base,
    };
    rig.runner
        .read_before_window(&rig.key, &session, params, &window, true)
        .await
        .err()
        .map(|not| match not {
            super::before::NotRead::Failed(why) => why,
            other => panic!("{params} wasn't read before the window: {other:?}"),
        })
}

/// The session's entries as the whole transcript maps them.
async fn entries(rig: &Rig) -> Vec<Entry> {
    let session = rig.runner.session(&rig.key).unwrap().unwrap();
    rig.runner
        .whole_transcript(&rig.key, &session)
        .await
        .unwrap()
        .1
}

/// The newest row before row `before` that is a model step's own row.
fn step_row(rows: &[Value], before: usize) -> usize {
    (0..before)
        .rev()
        .find(|&n| rows[n]["type"] == "assistant" || rows[n]["message"]["role"] == "assistant")
        .unwrap()
}

/// A session under a view whose window holds its newest messages, with a turn before the
/// window that carries every fact a message's entry takes from beside it: its prompt a
/// module's notice, its replies written under the first view, and a send delivered with
/// one of its tool results. Answers the rig and that turn's prompt and carrying step.
async fn session(shape: Shape) -> (Rig, usize, usize) {
    session_with(shape, &[]).await
}

/// [`session`]. The runner's index also holds an entry of origin `extra[i]`, which the
/// host's transcript doesn't, after the i-th of these rows, while `extra` names one: that
/// turn's prompt, its carrying step (on Pi, between the call and the message holding its
/// result), the row just before the window's cut, and a row inside the window.
async fn session_with(shape: Shape, extra: &[&'static str]) -> (Rig, usize, usize) {
    let (system, tools) = surface();
    let rows = shape.turns(0, 6, 3, 1_000);
    let mut rig = Rig::new(shape, rows).await;
    rig.index();
    // Setup: the first request numbers every part, and records the numbers.
    rig.step(&system, &tools).await;
    // A first view, keeping nearly everything, under which the next turn is written.
    let kept = rig.next() - 6;
    rig.hand_over(kept).await;
    rig.step(&system, &tools).await;
    let prompt = rig.next();
    rig.prompt();
    for _ in 0..3 {
        rig.step(&system, &tools).await;
        rig.reply();
    }
    let rows = rig.host.rows.lock().unwrap().clone();
    let carrier = step_row(&rows, step_row(&rows, rows.len()));
    rig.deliver_notice("magic-context", prompt);
    rig.land_send("ride_1", carrier);
    // Two more turns, then a second view whose window holds only the newest of them.
    for _ in 0..2 {
        rig.prompt();
        rig.step(&system, &tools).await;
        rig.reply();
        rig.step(&system, &tools).await;
    }
    // The window's cut is the row before its newest 5.
    let rows = rig.next();
    let extra: Vec<(usize, &str)> = [prompt, carrier, rows - 7, rows - 3]
        .into_iter()
        .zip(extra.iter().copied())
        .collect();
    rig.index_with(&extra);
    rig.hand_over(5).await;
    rig.step(&system, &tools).await;
    (rig, prompt, carrier)
}

async fn reads_before_the_window_answer_as_the_whole_transcript(shape: Shape) {
    let (rig, prompt, carrier) = session(shape).await;
    answers_as_the_whole_transcript(&rig, prompt, carrier).await;
}

/// Every read [`session`]'s provider can make before its window is answered without
/// reading the whole transcript, as the whole transcript answers it.
async fn answers_as_the_whole_transcript(rig: &Rig, prompt: usize, carrier: usize) {
    let base = rig
        .compaction()
        .sessions
        .window_base(&rig.key)
        .unwrap()
        .expect("the second view's cut starts a window");
    let all = entries(rig).await;
    let before: Vec<&Entry> = all.iter().filter(|e| e.ordinal <= base.ordinal).collect();
    let window: Vec<&Entry> = all.iter().filter(|e| e.ordinal > base.ordinal).collect();
    assert!(
        before.len() > 20 && !window.is_empty(),
        "{} before, {} in the window: {base:?}",
        before.len(),
        window.len()
    );

    // The turn before the window carries what it should: a notice, replies written under
    // the first view, and the send delivered with a tool result, beside a finished call.
    let entry = |mid: &str| all.iter().find(|entry| entry.mid == mid).unwrap();
    let json = |entry: &Entry| serde_json::to_value(entry).unwrap();
    assert!(entry(&mid(prompt)).ordinal <= base.ordinal);
    assert!(
        json(entry(&mid(prompt))).get("notice").is_some(),
        "no notice"
    );
    let carrying = json(entry(&mid(carrier)));
    assert!(
        carrying.get("generated_under").is_some(),
        "{carrying}: written under no view"
    );
    assert!(
        carrying.to_string().contains("note ride_1"),
        "{carrying}: no delivered send"
    );
    assert!(
        carrying.to_string().contains("completed"),
        "{carrying}: its call has no result"
    );

    // Tags: the carrying step's numbers, one from the first turn and one in the window.
    let tags_of =
        |entry: &Entry| -> Vec<u64> { entry.parts.iter().filter_map(|p| p.tag).collect() };
    let mut tags = tags_of(entry(&mid(carrier)));
    tags.push(tags_of(before[1])[0]);
    tags.extend(window.iter().flat_map(|entry| tags_of(entry)).take(1));
    assert!(tags.iter().any(|tag| *tag <= base.checkpoint));

    let calls = [
        ("one message", params(mids(&[&mid(carrier)]), false, None)),
        (
            "one message, compact",
            params(mids(&[&mid(carrier)]), true, None),
        ),
        (
            "several messages, one in the window",
            params(
                mids(&[
                    &mid(prompt),
                    &before[0].mid,
                    &mid(carrier),
                    &before[before.len() - 1].mid,
                    &before[3].mid,
                    &window[0].mid,
                    &mid(carrier),
                ]),
                false,
                None,
            ),
        ),
        (
            "part numbers",
            params(Select::Tags { tags: tags.clone() }, false, None),
        ),
        (
            "a page from an ordinal before the window",
            params(after(Some(3), Some(5)), false, None),
        ),
        (
            "a page from the first entry",
            params(after(None, Some(4)), true, None),
        ),
        (
            "a page within a size from before the window",
            params(after(Some(10), None), false, Some(30_000)),
        ),
        (
            "a page across the cut",
            params(after(Some(base.ordinal - 2), Some(6)), false, None),
        ),
        (
            "a page from before the window to its end",
            params(after(Some(base.ordinal - 1), Some(1_000)), false, None),
        ),
    ];
    for (label, params) in calls {
        let (answer, messages) = served(rig, &params).await;
        let expected = whole(rig, &params).await;
        assert!(messages > 0, "{label}: read nothing before the window");
        assert_eq!(
            serde_json::to_string(&answer).unwrap(),
            serde_json::to_string(&expected).unwrap(),
            "{label}: the answer isn't the whole transcript's"
        );
        assert!(
            answer["entries"].as_array().is_some_and(|e| !e.is_empty()),
            "{label}: {answer}"
        );
    }
}

#[tokio::test]
async fn opencode2_reads_before_the_window_answer_as_the_whole_transcript() {
    reads_before_the_window_answer_as_the_whole_transcript(Shape::Opencode2).await;
}

#[tokio::test]
async fn pi_reads_before_the_window_answer_as_the_whole_transcript() {
    reads_before_the_window_answer_as_the_whole_transcript(Shape::Pi).await;
}

/// Claude Code's host serves a message as the body a model request carried, not as the
/// row its compaction maps, so the rows read before the window come from its transcript
/// rows alone ([`crate::runner::host::Host::transcript_rows`]), each tool result from the
/// message after its call.
#[tokio::test]
async fn claude_code_reads_before_the_window_answer_as_the_whole_transcript() {
    reads_before_the_window_answer_as_the_whole_transcript(Shape::ClaudeCode).await;
}

/// The session's window base, and the index ordinals of its cut and of every entry the
/// runner wrote itself on the session's line.
fn indexed_cut(rig: &Rig) -> (crate::neutral::views::WindowBase, u64, Vec<u64>) {
    let base = rig
        .compaction()
        .sessions
        .window_base(&rig.key)
        .unwrap()
        .expect("the second view's cut starts a window");
    let lineage = rig.runner.session(&rig.key).unwrap().unwrap().lineage;
    let (cut, written) = rig
        .runner
        .store
        .read(&rig.key, |tx| {
            let cut = tx.entry_ordinal(&lineage, &base.through)?;
            Ok((cut, tx.runner_written_through(&lineage, u64::MAX)?))
        })
        .unwrap();
    (base, cut.expect("the index holds the cut"), written)
}

/// The runner's index holds entries the runner wrote itself, which the host's transcript
/// doesn't: before the window's cut, between the entries a read takes, and inside the
/// window. The index numbers each message after the first of them above the ordinal the
/// whole transcript gives it, so every read before the window looks each message up at
/// the index's ordinal for it, serves none of those entries, and gives the whole
/// transcript's bytes. The two reads a provider makes as it sets a session up, the cut's
/// message and a page from just before it on, read a message or two beside the window.
async fn runner_written_entries_answer_as_the_whole_transcript(shape: Shape) {
    let runner = ["runner"; 4];
    let (rig, prompt, carrier) = session_with(shape, &runner).await;
    let (base, cut, written) = indexed_cut(&rig);
    let before_cut = written.iter().filter(|at| **at < cut).count() as u64;
    assert!(
        before_cut >= 2 && written.len() as u64 > before_cut,
        "runner-written entries at {written:?}, the cut at {cut}"
    );
    assert_eq!(
        cut,
        base.ordinal + before_cut,
        "the index numbers the cut past the runner's own entries"
    );

    let setup = [
        (
            "the cut message",
            params(mids(&[&base.through]), true, None),
        ),
        (
            "a page from just before the cut on",
            params(after(Some(base.ordinal - 1), None), true, Some(512 << 10)),
        ),
    ];
    for (label, params) in setup {
        let (answer, messages) = served(&rig, &params).await;
        assert!(
            (1..=3).contains(&messages),
            "{label}: {messages} message reads"
        );
        let entries = answer["entries"].as_array().unwrap();
        assert_eq!(
            entries[0]["mid"],
            base.through.as_str(),
            "{label}: {answer}"
        );
        assert_eq!(entries[0]["ordinal"], base.ordinal, "{label}: {answer}");
        assert!(
            !answer.to_string().contains("thalamus-send-"),
            "{label} served an entry the runner wrote: {answer}"
        );
        same_bytes(label, &answer, &whole(&rig, &params).await);
    }
    answers_as_the_whole_transcript(&rig, prompt, carrier).await;
}

#[tokio::test]
async fn opencode2_runner_written_entries_answer_as_the_whole_transcript() {
    runner_written_entries_answer_as_the_whole_transcript(Shape::Opencode2).await;
}

#[tokio::test]
async fn pi_runner_written_entries_answer_as_the_whole_transcript() {
    runner_written_entries_answer_as_the_whole_transcript(Shape::Pi).await;
}

#[tokio::test]
async fn claude_code_runner_written_entries_answer_as_the_whole_transcript() {
    runner_written_entries_answer_as_the_whole_transcript(Shape::ClaudeCode).await;
}

/// Beside the runner's own entries, the index holds a host message the host's transcript
/// doesn't, before the window's cut. Leaving the runner's entries out still numbers the
/// cut one above the window's base: the index and the host's history disagree, so the
/// read is refused as `index_mismatch`, never answered from the whole transcript.
async fn an_index_still_numbering_the_cut_apart_is_refused_as_a_mismatch(shape: Shape) {
    let (rig, _, _) = session_with(shape, &["runner", "runner", "host", "runner"]).await;
    let (base, cut, written) = indexed_cut(&rig);
    let before_cut = written.iter().filter(|at| **at < cut).count() as u64;
    assert!(before_cut >= 1, "runner-written entries at {written:?}");
    assert_eq!(cut, base.ordinal + before_cut + 1);

    let read = params(mids(&[&base.through]), true, None);
    assert_eq!(
        why_whole(&rig, &read).await,
        Some("the runner's index doesn't number the cut as the window does")
    );
    let (whole_before, ..) = rig.host.reads();
    let refusal = rig
        .runner
        .compaction_serve(&rig.provider, "session.entries", read.clone())
        .await
        .expect_err("a read the index can't number was answered");
    assert_eq!(refusal.code, super::TRANSIENT, "{refusal:?}");
    assert_eq!(
        refusal.detail.unwrap()["cause"],
        super::INDEX_MISMATCH,
        "the cause"
    );
    assert_eq!(
        rig.host.reads().0,
        whole_before,
        "the read was answered from the whole transcript"
    );
}

#[tokio::test]
async fn opencode2_an_index_still_numbering_the_cut_apart_is_refused_as_a_mismatch() {
    an_index_still_numbering_the_cut_apart_is_refused_as_a_mismatch(Shape::Opencode2).await;
}

#[tokio::test]
async fn pi_an_index_still_numbering_the_cut_apart_is_refused_as_a_mismatch() {
    an_index_still_numbering_the_cut_apart_is_refused_as_a_mismatch(Shape::Pi).await;
}

/// An OpenCode 2 session a module stop cut mid-step, resumed after the module's restart,
/// and compacted again past the cut: the reply the stop cut off and the module's resume
/// prompt are on the host's history, and the window numbers them as entries whose parts
/// are all omitted, but intake never took them in (the session record's
/// `excluded_message_ids`), so the index numbers every later message two below the
/// window. A read before the later window counts them in as the window did: the cut's
/// own message and a page from just before it, which a provider reads whenever it sets
/// the session up, take the window's ordinals, and reads reaching the left-behind
/// messages serve them as the whole transcript does, with no part numbers.
///
/// The index holds the session's ids out of order where a live session's does: its
/// oldest messages, moved in from another host, keep ids sorting above every later one,
/// and two messages written a millisecond apart in the middle are indexed with their ids
/// swapped. Neither moves the left-behind messages, which sit near the end, right after
/// the newest entry whose id sorts below theirs.
#[tokio::test]
async fn opencode2_messages_a_restart_left_behind_keep_the_windows_ordinals_before_it() {
    use cortexkit_role_compaction::COMPACTION_OMITTED_PARTS_PROVIDES;
    let (system, tools) = surface();
    let shape = Shape::Opencode2;
    let mut rows = shape.turns(0, 6, 3, 1_000);
    for (n, row) in rows.iter_mut().enumerate().take(8) {
        row["id"] = json!(format!("msg_z{n:07}"));
    }
    let (swapped, next) = (13, 14);
    assert_eq!(rows[swapped]["type"], rows[next]["type"], "two steps");
    rows[swapped]["id"] = json!(mid(next));
    rows[next]["id"] = json!(mid(swapped));
    let mut rig = Rig::new(shape, rows).await;
    rig.runner.set_resume_after_restart(true);
    rig.mc
        .unrecorded
        .store(false, std::sync::atomic::Ordering::Relaxed);
    rig.mc
        .provides
        .lock()
        .unwrap()
        .push(COMPACTION_OMITTED_PARTS_PROVIDES.into());
    rig.index();
    rig.set_up(&system, &tools).await;
    assert!(rig.compaction().sessions.has_omitted_declaration(&rig.key));
    // A first view, keeping nearly everything.
    let kept = rig.next() - 6;
    rig.hand_over(kept).await;
    rig.step(&system, &tools).await;
    // A turn the module's stop cut: the reply it cut off, with a call that never ran,
    // then the prompt the module posted to resume the turn after its restart.
    rig.prompt();
    rig.step(&system, &tools).await;
    let cut_reply = rig.next();
    rig.push(json!({"id": mid(cut_reply), "type": "assistant",
    "time": {"created": rig.at_ms + 1},
    "content": [
        {"type": "text", "text": "Checking the example."},
        {"type": "tool", "id": "call_unrun", "name": "bash",
            "time": {"created": rig.at_ms + 1},
            "state": {"status": "error", "input": {},
                "error": {"type": "aborted", "message": "Tool execution interrupted"}}},
    ]}));
    let resume = rig.next();
    rig.push(json!({"id": mid(resume), "type": "user",
        "time": {"created": rig.at_ms + 2},
        "text": "[Thalamus resumes the interrupted turn]"}));
    rig.rewrite(|session| {
        session.excluded_message_ids.insert(mid(cut_reply));
        session.excluded_message_ids.insert(mid(resume));
    });
    // The resumed step, which marks the left-behind messages' parts omitted, then more
    // turns, and a second view whose cut is well past them.
    rig.step(&system, &tools).await;
    rig.reply();
    for _ in 0..4 {
        rig.prompt();
        rig.step(&system, &tools).await;
        rig.reply();
        rig.step(&system, &tools).await;
    }
    rig.index();
    rig.hand_over(5).await;
    rig.step(&system, &tools).await;

    let (base, cut, written) = indexed_cut(&rig);
    assert!(written.is_empty(), "runner-written entries at {written:?}");
    assert_eq!(
        base.ordinal,
        cut + 2,
        "the window numbers the two left-behind messages the index doesn't hold"
    );
    let all = entries(&rig).await;
    let entry = |n: usize| all.iter().find(|entry| entry.mid == mid(n)).unwrap();
    for left in [cut_reply, resume] {
        let left = entry(left);
        assert!(
            left.ordinal < base.ordinal - 2,
            "{left:?} isn't before the cut"
        );
        assert!(
            left.parts
                .iter()
                .all(|part| part.omitted && part.tag.is_none()),
            "{left:?} has a part the window numbers"
        );
    }
    let reads = [
        (
            "the cut message",
            params(mids(&[&base.through]), true, None),
        ),
        (
            "a page from just before the cut on",
            params(after(Some(base.ordinal - 1), None), true, Some(512 << 10)),
        ),
        (
            "a page across the left-behind messages",
            params(
                after(Some(entry(cut_reply).ordinal - 2), Some(5)),
                false,
                None,
            ),
        ),
        (
            "the left-behind messages by id",
            params(
                mids(&[&mid(resume), &mid(cut_reply), &mid(cut_reply + 2)]),
                false,
                None,
            ),
        ),
    ];
    for (label, params) in reads {
        assert_eq!(why_whole(&rig, &params).await, None, "{label}");
        let (answer, _) = served(&rig, &params).await;
        same_bytes(label, &answer, &whole(&rig, &params).await);
        let served: Vec<(&str, u64)> = answer["entries"]
            .as_array()
            .unwrap()
            .iter()
            .map(|entry| {
                (
                    entry["mid"].as_str().unwrap(),
                    entry["ordinal"].as_u64().unwrap(),
                )
            })
            .collect();
        for (mid, ordinal) in &served {
            assert_eq!(
                Some(*ordinal),
                all.iter()
                    .find(|entry| entry.mid == *mid)
                    .map(|entry| entry.ordinal),
                "{label}: {mid} isn't at the window's ordinal"
            );
        }
        if label.contains("left-behind") {
            for left in [cut_reply, resume] {
                assert!(
                    served.iter().any(|(served, _)| *served == mid(left)),
                    "{label}: {} not served: {answer}",
                    mid(left)
                );
            }
        } else {
            assert_eq!(served[0], (base.through.as_str(), base.ordinal), "{label}");
        }
    }

    // A left-behind message written long before the entry its id places it after says
    // the index's order isn't the host's there: the read is refused, never served at a
    // guessed ordinal.
    for row in rig.host.rows.lock().unwrap().iter_mut() {
        if row["id"] == mid(cut_reply) {
            row["time"]["created"] = json!(1);
        }
    }
    assert_eq!(
        why_whole(&rig, &params(mids(&[&base.through]), true, None)).await,
        Some("a message a restart left behind was written apart from the entries its id places it between")
    );
}

/// Hand over a view whose cut is the newest model step's own row before row `before`:
/// a step that called a tool, whose result Pi stores in the row after it. Answers the
/// cut's row.
async fn cut_at(rig: &mut Rig, before: usize) -> usize {
    let rows = rig.host.rows.lock().unwrap().clone();
    let cut = step_row(&rows, before);
    rig.hand_over(rows.len() - 1 - cut).await;
    cut
}

/// A session its provider's views cut twice, each time at a model step's own row, as a
/// provider cuts a session where a summary ends: the newest summary ends at the second
/// cut, and the window keeps about the newest `kept` rows after it. Answers the rig and
/// the two cuts' rows, oldest first.
async fn cut_twice(shape: Shape, kept: usize) -> (Rig, usize, usize) {
    cut_twice_recorded(shape, kept, true).await
}

/// [`cut_twice`]. Unless `recorded`, every request up to the second cut's window renders
/// as a build that recorded no part numbers did, and the requests after it record only
/// the window's numbers, since a request records the newest messages no earlier request
/// recorded: no message up to the second cut has its numbers recorded.
async fn cut_twice_recorded(shape: Shape, kept: usize, recorded: bool) -> (Rig, usize, usize) {
    let (system, tools) = surface();
    let mut rig = Rig::new(shape, shape.turns(0, 6, 3, 1_000)).await;
    rig.records = recorded;
    rig.index();
    // Setup: the first request numbers every part, and records the numbers if it records
    // any.
    rig.step(&system, &tools).await;
    let middle = rig.next() / 2;
    let first = cut_at(&mut rig, middle).await;
    rig.step(&system, &tools).await;
    while rig.next() < first + kept + 40 {
        rig.prompt();
        for _ in 0..3 {
            rig.step(&system, &tools).await;
            rig.reply();
        }
    }
    rig.index();
    let newest = rig.next() - kept;
    let second = cut_at(&mut rig, newest).await;
    rig.step(&system, &tools).await;
    if !recorded {
        rig.records = true;
        rig.step(&system, &tools).await;
    }
    (rig, first, second)
}

/// The session's window as stored, checked to start after the cut at row `cut`.
fn window_of(rig: &Rig, cut: usize) -> crate::neutral::views::WindowBase {
    let base = rig
        .compaction()
        .sessions
        .window_base(&rig.key)
        .unwrap()
        .expect("the view's cut starts a window");
    assert_eq!(base.through, mid(cut), "{base:?}");
    base
}

/// [`served`], which also lists from the host no more than the window's own rows, and
/// leaves the session's compaction state, its window included, as it was: model
/// requests still render from the messages after the cut.
async fn served_beside_the_window(rig: &Rig, cut: usize, params: &Value) -> (Value, usize) {
    let stored = rig.stored();
    let (_, listed, _) = rig.host.reads();
    let served = served(rig, params).await;
    let listed = rig.host.reads().1 - listed;
    let window_rows = rig.next() - cut - 1;
    assert!(
        listed <= window_rows,
        "{params}: {listed} rows listed, {window_rows} in the window"
    );
    assert_eq!(rig.stored(), stored, "{params} changed the session's state");
    served
}

fn same_bytes(label: &str, answer: &Value, whole: &Value) {
    assert_eq!(
        serde_json::to_string(answer).unwrap(),
        serde_json::to_string(whole).unwrap(),
        "{label}: the answer isn't the whole transcript's"
    );
}

/// A provider setting a session up reads the newest summary's end, the message the
/// view's cut names, in compact form: one message read, not the whole transcript. Now
/// and then it walks back over older summaries' ends too: a message read for each, and
/// on Pi the message holding an earlier cut's tool result.
async fn the_cut_message_costs_one_message_read(shape: Shape) {
    let (rig, first, second) = cut_twice(shape, 12).await;
    let base = window_of(&rig, second);

    let cut = params(mids(&[&mid(second)]), true, None);
    let (answer, messages) = served_beside_the_window(&rig, second, &cut).await;
    assert_eq!(messages, 1, "the cut message took {messages} message reads");
    let entries = answer["entries"].as_array().unwrap();
    assert_eq!(entries.len(), 1, "{answer}");
    assert_eq!(entries[0]["mid"], mid(second).as_str());
    assert_eq!(entries[0]["ordinal"], base.ordinal);
    same_bytes("the cut message", &answer, &whole(&rig, &cut).await);

    let ends = params(mids(&[&mid(second), &mid(first)]), true, None);
    let (answer, messages) = served_beside_the_window(&rig, second, &ends).await;
    let results_apart = usize::from(shape != Shape::Opencode2);
    assert_eq!(messages, 2 + results_apart, "two summaries' ends");
    assert_eq!(answer["entries"].as_array().unwrap().len(), 2, "{answer}");
    same_bytes("two summaries' ends", &answer, &whole(&rig, &ends).await);
}

#[tokio::test]
async fn opencode2_the_cut_message_costs_one_message_read() {
    the_cut_message_costs_one_message_read(Shape::Opencode2).await;
}

#[tokio::test]
async fn pi_the_cut_message_costs_one_message_read() {
    the_cut_message_costs_one_message_read(Shape::Pi).await;
}

#[tokio::test]
async fn claude_code_the_cut_message_costs_one_message_read() {
    the_cut_message_costs_one_message_read(Shape::ClaudeCode).await;
}

/// A provider setting a session up pages, in compact form and 512 KiB at a time, from
/// the newest summary's end on: the cut's message and the window after it. That reads
/// the cut's message and nothing else beside the window the step reads anyway; a page
/// ending inside the window says where to continue, and the read continuing from there
/// is the window's alone.
async fn a_page_from_the_cut_on_costs_the_cut_message_and_the_window(shape: Shape) {
    let (rig, _, second) = cut_twice(shape, 40).await;
    let base = window_of(&rig, second);
    let window = entries(&rig)
        .await
        .into_iter()
        .filter(|entry| entry.ordinal > base.ordinal)
        .count();
    let page = |after_ordinal: u64, max_bytes: u64| {
        params(after(Some(after_ordinal), None), true, Some(max_bytes))
    };

    let setup = page(base.ordinal - 1, 512 << 10);
    let (answer, messages) = served_beside_the_window(&rig, second, &setup).await;
    assert_eq!(messages, 1, "the page took {messages} message reads");
    let entries = answer["entries"].as_array().unwrap();
    assert_eq!(entries[0]["mid"], mid(second).as_str(), "{answer}");
    assert_eq!(
        entries.len(),
        1 + window,
        "the cut's entry and the window's"
    );
    assert!(answer["next_after"].is_null(), "{answer}");
    same_bytes(
        "a page from the cut on",
        &answer,
        &whole(&rig, &setup).await,
    );

    let first = page(base.ordinal - 1, 4_000);
    let (answer, messages) = served_beside_the_window(&rig, second, &first).await;
    assert_eq!(messages, 1);
    same_bytes(
        "a small page from the cut on",
        &answer,
        &whole(&rig, &first).await,
    );
    let next = answer["next_after"]
        .as_u64()
        .unwrap_or_else(|| panic!("a small page ends inside the window: {answer}"));
    assert!(next >= base.ordinal, "{answer}");
    let rest = page(next, 4_000);
    let (answer, messages) = served_beside_the_window(&rig, second, &rest).await;
    assert_eq!(messages, 0, "the window alone answers the page after");
    same_bytes("the page after", &answer, &whole(&rig, &rest).await);
}

#[tokio::test]
async fn opencode2_a_page_from_the_cut_on_costs_the_cut_message_and_the_window() {
    a_page_from_the_cut_on_costs_the_cut_message_and_the_window(Shape::Opencode2).await;
}

#[tokio::test]
async fn pi_a_page_from_the_cut_on_costs_the_cut_message_and_the_window() {
    a_page_from_the_cut_on_costs_the_cut_message_and_the_window(Shape::Pi).await;
}

#[tokio::test]
async fn claude_code_a_page_from_the_cut_on_costs_the_cut_message_and_the_window() {
    a_page_from_the_cut_on_costs_the_cut_message_and_the_window(Shape::ClaudeCode).await;
}

/// The number of entries in the session's window after `base`'s cut.
async fn window_len(rig: &Rig, base: &crate::neutral::views::WindowBase) -> usize {
    entries(rig)
        .await
        .into_iter()
        .filter(|entry| entry.ordinal > base.ordinal)
        .count()
}

/// The highest part number `answer`'s entry of message `mid` carries.
fn highest_number(answer: &Value, mid: &str) -> u64 {
    answer["entries"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["mid"] == mid)
        .unwrap_or_else(|| panic!("{mid} isn't in {answer}"))["parts"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|part| part["tag"].as_u64())
        .max()
        .unwrap_or_else(|| panic!("{mid} carries no number: {answer}"))
}

/// A provider's setup reads at the cut of a session no request of which recorded the
/// cut message's numbers: its history was rendered by a build that recorded none, and
/// since the cut its requests show only the window. The cut's numbered parts are the
/// last before the window, so they end at the window's checkpoint. Each read takes the
/// cut's message and nothing else beside the window, with the whole transcript's bytes.
/// A page from earlier on, and a walk back to an older summary's end, which no request
/// recorded either, are numbered from the runner's numbers table, again with the whole
/// transcript's bytes and without reading it.
async fn the_cut_message_without_recorded_numbers_costs_one_message_read(shape: Shape) {
    let (rig, first, second) = cut_twice_recorded(shape, 40, false).await;
    let base = window_of(&rig, second);
    let numbers = rig.numbers();
    assert!(!numbers.is_empty(), "the window's numbers aren't recorded");
    assert!(
        numbers
            .iter()
            .all(|(number, ..)| *number > base.checkpoint as i64),
        "a number up to the cut is recorded: {base:?} {numbers:?}"
    );
    let window = window_len(&rig, &base).await;

    for compact in [true, false] {
        let cut = params(mids(&[&mid(second)]), compact, None);
        let (answer, messages) = served_beside_the_window(&rig, second, &cut).await;
        assert_eq!(messages, 1, "the cut message took {messages} message reads");
        assert_eq!(answer["entries"].as_array().unwrap().len(), 1, "{answer}");
        assert_eq!(highest_number(&answer, &mid(second)), base.checkpoint);
        same_bytes("the cut message", &answer, &whole(&rig, &cut).await);
    }

    let setup = params(after(Some(base.ordinal - 1), None), true, Some(512 << 10));
    let (answer, messages) = served_beside_the_window(&rig, second, &setup).await;
    assert_eq!(messages, 1, "the page took {messages} message reads");
    let entries = answer["entries"].as_array().unwrap();
    assert_eq!(entries[0]["mid"], mid(second).as_str(), "{answer}");
    assert_eq!(
        entries.len(),
        1 + window,
        "the cut's entry and the window's"
    );
    same_bytes(
        "a page from the cut on",
        &answer,
        &whole(&rig, &setup).await,
    );

    for (label, read) in [
        (
            "a page across the cut",
            params(after(Some(base.ordinal - 4), Some(6)), false, None),
        ),
        (
            "a page from the first entry",
            params(after(None, Some(4)), true, None),
        ),
    ] {
        let (answer, _) = served_beside_the_window(&rig, second, &read).await;
        same_bytes(label, &answer, &whole(&rig, &read).await);
    }

    // A walk back to an older summary's end, which no request recorded the numbers of,
    // is numbered from the runner's numbers table like any other message.
    let walk = params(mids(&[&mid(second), &mid(first)]), true, None);
    assert_eq!(why_whole(&rig, &walk).await, None);
    let (answer, _) = served_beside_the_window(&rig, second, &walk).await;
    same_bytes(
        "a walk back to the first cut",
        &answer,
        &whole(&rig, &walk).await,
    );
}

#[tokio::test]
async fn opencode2_the_cut_message_without_recorded_numbers_costs_one_message_read() {
    the_cut_message_without_recorded_numbers_costs_one_message_read(Shape::Opencode2).await;
}

#[tokio::test]
async fn pi_the_cut_message_without_recorded_numbers_costs_one_message_read() {
    the_cut_message_without_recorded_numbers_costs_one_message_read(Shape::Pi).await;
}

/// A session moved here from another host, whose first request here rendered its whole
/// history, numbered by position, before its provider's first view arrived; that view
/// cuts at the history's newest model step, with a numbering checkpoint `above` the
/// cut's highest positional number. The window after the cut is numbered from the
/// checkpoint, while the cut's message keeps its positional numbers, which only that
/// first request recorded. Three turns follow. Answers the rig, the cut's row and that
/// highest positional number.
async fn moved_session(shape: Shape, above: u64) -> (Rig, usize, u64) {
    let (system, tools) = surface();
    let mut rig = Rig::new(shape, shape.turns(0, 6, 3, 1_000)).await;
    rig.index();
    rig.step(&system, &tools).await;
    let rows = rig.host.rows.lock().unwrap().clone();
    let cut = step_row(&rows, rows.len());
    let positional = entries(&rig)
        .await
        .iter()
        .find(|entry| entry.mid == mid(cut))
        .and_then(super::tagged)
        .map(|(_, high)| high)
        .unwrap();
    rig.move_in(cut, positional + above);
    rig.prompt();
    rig.step(&system, &tools).await;
    for _ in 0..3 {
        rig.prompt();
        for _ in 0..3 {
            rig.step(&system, &tools).await;
            rig.reply();
        }
    }
    rig.index();
    (rig, cut, positional)
}

/// A provider's setup reads at a moved session's cut, as when a session's history was
/// moved in from another host: the cut's message keeps its positional numbers, far below
/// the window's checkpoint when the provider's numbering ran ahead of the runner's, as
/// on production.
/// Each read takes the cut's message and nothing else beside the window, with the whole
/// transcript's bytes; a page from a few entries before the cut takes the moved history's
/// recorded numbers. After the provider's next view cuts inside the window, the new cut's
/// numbers end at its checkpoint, and reads walking back to the move's cut, or paging
/// across it, still answer as the whole transcript does.
async fn a_moved_sessions_cut_message_costs_one_message_read(shape: Shape) {
    let (system, tools) = surface();
    let results_apart = usize::from(shape == Shape::Pi);
    for above in [3, 10_000] {
        let (mut rig, moved, positional) = moved_session(shape, above).await;
        let base = window_of(&rig, moved);
        assert_eq!(base.checkpoint, positional + above, "{base:?}");
        let window = window_len(&rig, &base).await;

        let cut = params(mids(&[&mid(moved)]), true, None);
        let (answer, messages) = served_beside_the_window(&rig, moved, &cut).await;
        assert_eq!(messages, 1, "the cut message took {messages} message reads");
        assert_eq!(highest_number(&answer, &mid(moved)), positional, "{answer}");
        same_bytes("the move's cut", &answer, &whole(&rig, &cut).await);

        let setup = params(after(Some(base.ordinal - 1), None), true, Some(512 << 10));
        let (answer, messages) = served_beside_the_window(&rig, moved, &setup).await;
        assert_eq!(messages, 1, "the page took {messages} message reads");
        let entries = answer["entries"].as_array().unwrap();
        assert_eq!(entries[0]["mid"], mid(moved).as_str(), "{answer}");
        assert_eq!(
            entries.len(),
            1 + window,
            "the cut's entry and the window's"
        );
        same_bytes(
            "a page from the move's cut on",
            &answer,
            &whole(&rig, &setup).await,
        );

        let across = params(after(Some(base.ordinal - 4), Some(6)), false, None);
        let (answer, _) = served_beside_the_window(&rig, moved, &across).await;
        same_bytes(
            "a page across the move's cut",
            &answer,
            &whole(&rig, &across).await,
        );

        let moved_ordinal = base.ordinal;
        let newest = rig.next() - 6;
        let second = cut_at(&mut rig, newest).await;
        rig.step(&system, &tools).await;
        let base = window_of(&rig, second);
        assert!(base.checkpoint > positional + above, "{base:?}");

        let cut = params(mids(&[&mid(second)]), true, None);
        let (answer, messages) = served_beside_the_window(&rig, second, &cut).await;
        assert_eq!(messages, 1, "the cut message took {messages} message reads");
        assert_eq!(highest_number(&answer, &mid(second)), base.checkpoint);
        same_bytes(
            "the cut after the move's",
            &answer,
            &whole(&rig, &cut).await,
        );

        let setup = params(after(Some(base.ordinal - 1), None), true, Some(512 << 10));
        let (answer, messages) = served_beside_the_window(&rig, second, &setup).await;
        assert_eq!(messages, 1, "the page took {messages} message reads");
        same_bytes(
            "a page from the cut after the move's on",
            &answer,
            &whole(&rig, &setup).await,
        );

        let ends = params(mids(&[&mid(second), &mid(moved)]), true, None);
        let (answer, messages) = served_beside_the_window(&rig, second, &ends).await;
        assert_eq!(messages, 2 + results_apart, "two summaries' ends");
        assert_eq!(highest_number(&answer, &mid(moved)), positional, "{answer}");
        same_bytes("two summaries' ends", &answer, &whole(&rig, &ends).await);

        let across = params(after(Some(moved_ordinal - 2), Some(1_000)), true, None);
        let (answer, _) = served_beside_the_window(&rig, second, &across).await;
        same_bytes(
            "a page from before the move's cut to the end",
            &answer,
            &whole(&rig, &across).await,
        );
    }
}

#[tokio::test]
async fn opencode2_a_moved_sessions_cut_message_costs_one_message_read() {
    a_moved_sessions_cut_message_costs_one_message_read(Shape::Opencode2).await;
}

#[tokio::test]
async fn pi_a_moved_sessions_cut_message_costs_one_message_read() {
    a_moved_sessions_cut_message_costs_one_message_read(Shape::Pi).await;
}

/// A session moved here from another host whose first step here rendered from its moved
/// view. No request ever showed, or recorded, the positional numbers of the move's cut
/// message, which the window's cut names. Its provider numbered the moved history up to
/// a checkpoint `offset` from the cut's highest positional number: above it, as usual,
/// or just below it, so that the window's first number is that positional number too.
/// Answers the rig, the cut's row and that highest positional number.
async fn moved_unrecorded(shape: Shape, offset: i64) -> (Rig, usize, u64) {
    let (system, tools) = surface();
    let mut rig = Rig::new(shape, shape.turns(0, 6, 3, 1_000)).await;
    rig.index();
    let rows = rig.host.rows.lock().unwrap().clone();
    let cut = step_row(&rows, rows.len());
    let positional = entries(&rig)
        .await
        .iter()
        .find(|entry| entry.mid == mid(cut))
        .and_then(super::tagged)
        .map(|(_, high)| high)
        .unwrap();
    rig.move_in(cut, positional.checked_add_signed(offset).unwrap());
    rig.prompt();
    rig.step(&system, &tools).await;
    for _ in 0..3 {
        rig.prompt();
        for _ in 0..3 {
            rig.step(&system, &tools).await;
            rig.reply();
        }
    }
    rig.index();
    (rig, cut, positional)
}

/// A provider setting up a moved session whose cut message's numbers no request
/// recorded reads that message, then pages from it on, again and again: on production,
/// four reads at a time, each of which read the whole transcript. An earlier build read
/// it whole once and recorded the numbers it gave the cut message. Now every one of the
/// reads takes its numbers from the runner's numbers table, which holds the moved
/// history's positional numbers (the fill writes the cut message's row when the moved
/// view's install deleted it), so none reads the whole transcript, each reads just the
/// cut's message, and nothing is recorded for that message. Every answer is the whole
/// transcript's, byte for byte, with the checkpoint above the positional numbers or just
/// below them.
async fn a_moved_sessions_unrecorded_cut_is_never_read_whole(shape: Shape) {
    for offset in [3, 10_000, -1] {
        let (rig, moved, positional) = moved_unrecorded(shape, offset).await;
        let base = window_of(&rig, moved);
        assert_eq!(
            base.checkpoint,
            positional.checked_add_signed(offset).unwrap(),
            "{base:?}"
        );
        let of_cut = |numbers: Vec<(i64, i64, String, String)>| {
            numbers
                .into_iter()
                .filter(|(_, _, recorded, _)| *recorded == mid(moved))
                .collect::<Vec<_>>()
        };
        assert!(
            of_cut(rig.numbers()).is_empty(),
            "a request recorded the cut"
        );
        let cut = params(mids(&[&mid(moved)]), true, None);
        let page = params(after(Some(base.ordinal - 1), None), true, Some(512 << 10));
        for (label, read) in [
            ("the move's cut", &cut),
            ("a page from the move's cut on", &page),
            ("the move's cut again", &cut),
            ("a page from the move's cut on again", &page),
        ] {
            let (answer, messages) = served_beside_the_window(&rig, moved, read).await;
            assert_eq!(messages, 1, "{label} took {messages} message reads");
            assert_eq!(highest_number(&answer, &mid(moved)), positional, "{answer}");
            same_bytes(label, &answer, &whole(&rig, read).await);
        }
        assert!(
            of_cut(rig.numbers()).is_empty(),
            "the cut's numbers were recorded"
        );
    }
}

#[tokio::test]
async fn opencode2_a_moved_sessions_unrecorded_cut_is_never_read_whole() {
    a_moved_sessions_unrecorded_cut_is_never_read_whole(Shape::Opencode2).await;
}

#[tokio::test]
async fn pi_a_moved_sessions_unrecorded_cut_is_never_read_whole() {
    a_moved_sessions_unrecorded_cut_is_never_read_whole(Shape::Pi).await;
}

/// The session behind [`one_message_before_the_window_reads_a_few_messages`]: `rows`
/// rows, under a view whose window keeps the newest `kept`.
async fn long_session(shape: Shape, rows: usize, kept: usize) -> Rig {
    let (system, tools) = surface();
    let per_turn = shape.turns(0, 1, 8, 0).len();
    let mut history = shape.turns(0, rows / per_turn, 8, 1_000);
    history.extend(shape.prompt(history.len(), 1_000 + history.len() as u64));
    let mut rig = Rig::new(shape, history).await;
    rig.index();
    rig.set_up(&system, &tools).await;
    rig.hand_over(kept).await;
    rig.step(&system, &tools).await;
    rig
}

/// What a read before the window costs, against the whole-transcript read it replaces.
struct Cost {
    /// Messages read one at a time, rows listed and milliseconds, for the read itself.
    messages: usize,
    listed: usize,
    served_ms: f64,
    /// Rows listed and milliseconds for the same read answered from the whole
    /// transcript, as the runner answered it before.
    whole_listed: usize,
    whole_ms: f64,
}

/// The [`Cost`] of reading `params`, whose answer both ways is checked to be the same.
async fn cost(rig: &Rig, params: &Value) -> (Value, Cost) {
    let (_, listed_before, messages_before) = rig.host.reads();
    let started = std::time::Instant::now();
    let (answer, _) = served(rig, params).await;
    let served_ms = started.elapsed().as_secs_f64() * 1e3;
    let (_, listed_after, messages_after) = rig.host.reads();
    let started = std::time::Instant::now();
    let expected = whole(rig, params).await;
    let whole_ms = started.elapsed().as_secs_f64() * 1e3;
    let (_, listed_whole, _) = rig.host.reads();
    same_bytes(&params.to_string(), &answer, &expected);
    let cost = Cost {
        messages: messages_after - messages_before,
        listed: listed_after - listed_before,
        served_ms,
        whole_listed: listed_whole - listed_after,
        whole_ms,
    };
    (answer, cost)
}

/// The [`Cost`] of reading one model step's message a third of the way into the session,
/// before the window.
async fn one_message_cost(rig: &Rig) -> Cost {
    let rows = rig.host.rows.lock().unwrap().clone();
    let carrier = step_row(&rows, rows.len() / 3);
    let (answer, cost) = cost(rig, &params(mids(&[&mid(carrier)]), false, None)).await;
    assert_eq!(answer["entries"][0]["mid"], mid(carrier).as_str());
    cost
}

/// A read of one message before the window reads that message and the few its entry
/// takes facts from, never the whole transcript: the window's own read lists only the
/// window's rows.
async fn one_message_before_the_window_reads_a_few_messages(shape: Shape) {
    const KEPT: usize = 40;
    let rig = long_session(shape, 400, KEPT).await;
    let cost = one_message_cost(&rig).await;
    assert!(
        cost.messages <= 4,
        "{} messages read one at a time",
        cost.messages
    );
    assert!(cost.listed <= KEPT, "{} rows listed", cost.listed);
    assert_eq!(
        cost.whole_listed,
        rig.next(),
        "the whole transcript lists every row"
    );
}

#[tokio::test]
async fn opencode2_one_message_before_the_window_reads_a_few_messages() {
    one_message_before_the_window_reads_a_few_messages(Shape::Opencode2).await;
}

#[tokio::test]
async fn pi_one_message_before_the_window_reads_a_few_messages() {
    one_message_before_the_window_reads_a_few_messages(Shape::Pi).await;
}

/// Reads before the window on a 6,000-message session whose window keeps the newest 500,
/// measured: what each reads and how long it takes, against the whole-transcript read it
/// replaces. One message a third of the way in; the cut's message, as a provider's setup
/// reads it; and a page from the cut on, 512 KiB in compact form, as setup pages it.
/// Release mode with `--nocapture` prints numbers worth reading.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "a measurement: run in release mode with --nocapture"]
async fn reads_before_the_window_on_a_6000_message_session() {
    for shape in [Shape::Opencode2, Shape::Pi] {
        let rig = long_session(shape, 6_000, 500).await;
        let base = rig
            .compaction()
            .sessions
            .window_base(&rig.key)
            .unwrap()
            .unwrap();
        let reads = [
            ("one message", None),
            (
                "the cut message",
                Some(params(mids(&[&base.through]), true, None)),
            ),
            (
                "a page from the cut on",
                Some(params(
                    after(Some(base.ordinal - 1), None),
                    true,
                    Some(512 << 10),
                )),
            ),
        ];
        for (label, read) in reads {
            let cost = match read {
                None => one_message_cost(&rig).await,
                Some(read) => cost(&rig, &read).await.1,
            };
            println!(
                "{label} before the window {shape:?}: messages={} read: {} one at a time, \
                 {} rows listed, {:.1} ms; whole transcript: {} rows listed, {:.1} ms",
                rig.next(),
                cost.messages,
                cost.listed,
                cost.served_ms,
                cost.whole_listed,
                cost.whole_ms
            );
            assert!(cost.messages <= 4, "{label}");
        }
    }
}

/// Pi answers a call no result row will answer with `No result provided`, as an error,
/// once a user message follows it (`crate::neutral::pi::results_in_runs`). A read of
/// such a call's message before the window reads the message after it, finds the call
/// closed there, and answers as the whole transcript does.
#[tokio::test]
async fn pi_a_call_closed_without_a_result_before_the_window_reads_as_the_whole_transcript() {
    let (system, tools) = surface();
    let mut rows = Shape::Pi.turns(0, 6, 3, 1_000);
    let call = step_row(&rows, rows.len() / 2);
    // The call's result row never written: a prompt follows the call instead.
    rows[call + 1] = Shape::Pi
        .prompt(call + 1, 1_000 + call as u64 + 1)
        .remove(0);
    let mut rig = Rig::new(Shape::Pi, rows).await;
    rig.index();
    rig.step(&system, &tools).await;
    rig.hand_over(6).await;
    rig.step(&system, &tools).await;
    let base = window_of(&rig, rig.next() - 7);

    let whole_entry = entries(&rig)
        .await
        .into_iter()
        .find(|entry| entry.mid == mid(call))
        .unwrap();
    assert!(whole_entry.ordinal < base.ordinal, "{base:?}");
    let closed = whole_entry
        .parts
        .iter()
        .find_map(|part| match &part.body {
            cortexkit_role_compaction::part::PartBody::Tool(tool) => Some(tool),
            _ => None,
        })
        .unwrap();
    assert_eq!(
        closed.status,
        cortexkit_role_compaction::part::ToolStatus::Error
    );
    assert_eq!(closed.output.as_deref(), Some("No result provided"));

    let read = params(mids(&[&mid(call)]), false, None);
    let (answer, messages) = served(&rig, &read).await;
    assert_eq!(messages, 2, "the call's message and the prompt after it");
    assert_eq!(answer["entries"].as_array().unwrap().len(), 1, "{answer}");
    assert!(
        answer.to_string().contains("No result provided"),
        "{answer}"
    );
    same_bytes(
        "a call closed without a result",
        &answer,
        &whole(&rig, &read).await,
    );
}

/// A session whose final tool result isn't written yet, with its first cut keeping
/// either the running call (`kept = 1`) or no messages (`kept = 0`).
async fn running_tool_window(shape: Shape, kept: usize) -> (Rig, usize) {
    let (system, tools) = surface();
    let mut rows = shape.turns(0, 4, 3, 1_000);
    rows.pop();
    let call = rows.len() - 1;
    let mut rig = Rig::new(shape, rows).await;
    rig.index();
    rig.step(&system, &tools).await;
    rig.hand_over(kept).await;
    rig.step(&system, &tools).await;
    (rig, call)
}

async fn an_after_read_reaches_a_running_tool_at_the_cut(shape: Shape) {
    use cortexkit_role_compaction::part::{PartBody, ToolStatus};

    let (rig, call) = running_tool_window(shape, 1).await;
    let base = window_of(&rig, call - 1);
    let in_window = params(after(Some(base.ordinal), Some(512)), false, None);
    let (answer, messages) = served(&rig, &in_window).await;
    assert_eq!(messages, 0, "the newest call is still in the window");
    same_bytes(
        "in-window running call",
        &answer,
        &whole(&rig, &in_window).await,
    );
    let [entry]: [Entry; 1] = serde_json::from_value(answer["entries"].clone()).unwrap();
    assert_eq!(entry.mid, mid(call));
    let tool = entry
        .parts
        .iter()
        .find_map(|part| match &part.body {
            PartBody::Tool(tool) => Some(tool),
            _ => None,
        })
        .unwrap();
    assert_eq!(tool.status, ToolStatus::Running);
    assert!(tool.output.is_none());

    // Use a fresh session: a view can't cut out a running call in its existing window.
    let (rig, call) = running_tool_window(shape, 0).await;
    let base = window_of(&rig, call);
    let before = params(after(Some(base.ordinal - 2), Some(512)), false, None);
    let (answer, _) = served_beside_the_window(&rig, call, &before).await;
    same_bytes(
        "before-window running call",
        &answer,
        &whole(&rig, &before).await,
    );
    let page: Vec<Entry> = serde_json::from_value(answer["entries"].clone()).unwrap();
    assert_eq!(page.len(), 2);
    assert_eq!(page.last(), Some(&entry));
}

#[tokio::test]
async fn pi_an_after_read_reaches_a_running_tool_at_the_cut() {
    an_after_read_reaches_a_running_tool_at_the_cut(Shape::Pi).await;
}

#[tokio::test]
async fn claude_code_an_after_read_reaches_a_running_tool_at_the_cut() {
    an_after_read_reaches_a_running_tool_at_the_cut(Shape::ClaudeCode).await;
}

async fn a_missing_tool_result_in_the_window_refuses_a_read_before_it(shape: Shape) {
    let (system, tools) = surface();
    let mut rows = shape.turns(0, 4, 3, 1_000);
    let call = rows.len() - 2;
    // A row at the expected result's ordinal does not answer the call.
    match shape {
        Shape::Pi => rows[call + 1]["message"]["toolCallId"] = json!("unrelated"),
        Shape::ClaudeCode => {
            rows[call + 1]["message"]["content"][0]["tool_use_id"] = json!("unrelated");
        }
        Shape::Opencode2 => unreachable!(),
    }
    let mut rig = Rig::new(shape, rows).await;
    rig.index();
    rig.step(&system, &tools).await;
    rig.hand_over(1).await;
    rig.step(&system, &tools).await;
    let base = window_of(&rig, call);
    let read = params(after(Some(base.ordinal - 1), Some(512)), false, None);
    assert_eq!(
        why_whole(&rig, &read).await,
        Some("a tool call's result isn't in the messages after it")
    );
}

#[tokio::test]
async fn pi_a_missing_tool_result_in_the_window_refuses_a_read_before_it() {
    a_missing_tool_result_in_the_window_refuses_a_read_before_it(Shape::Pi).await;
}

#[tokio::test]
async fn claude_code_a_missing_tool_result_in_the_window_refuses_a_read_before_it() {
    a_missing_tool_result_in_the_window_refuses_a_read_before_it(Shape::ClaudeCode).await;
}

#[tokio::test]
async fn pi_a_read_before_the_window_returns_a_partially_answered_step() {
    let (system, tools) = surface();
    let mut rows = Shape::Pi.turns(0, 4, 3, 1_000);
    let call = rows.len() - 2;
    // The first result is written, but the second call is still running.
    let parts = rows[call]["message"]["content"].as_array_mut().unwrap();
    let mut second = parts.last().unwrap().clone();
    second["id"] = json!("second-call");
    parts.push(second);

    let mut rig = Rig::new(Shape::Pi, rows).await;
    rig.index();
    rig.step(&system, &tools).await;
    rig.hand_over(1).await;
    rig.step(&system, &tools).await;
    let base = window_of(&rig, call);
    let read = params(after(Some(base.ordinal - 1), Some(512)), false, None);
    let (answer, _) = served_beside_the_window(&rig, call, &read).await;
    same_bytes(
        "partially answered step",
        &answer,
        &whole(&rig, &read).await,
    );
}

#[tokio::test]
async fn pi_reused_call_ids_keep_their_own_results_in_the_window_and_paged_reads() {
    use cortexkit_role_compaction::part::PartBody;

    let (system, tools) = surface();
    for second_result in [Some("second result"), None] {
        let mut rows = Shape::Pi.turns(0, 6, 3, 1_000);
        let a = step_row(&rows, rows.len() / 2 - 3);
        let b = step_row(&rows, rows.len() / 2);
        assert!(a + 1 < b);
        for call in [a, b] {
            rows[call]["message"]["content"][2]["id"] = "reused".into();
            rows[call + 1]["message"]["toolCallId"] = "reused".into();
        }
        rows[a + 1]["message"]["content"][0]["text"] = "first result".into();
        if let Some(second) = second_result {
            rows[b + 1]["message"]["content"][0]["text"] = second.into();
        } else {
            rows[b + 1] = Shape::Pi.prompt(b + 1, 1_000 + b as u64 + 1).remove(0);
        }
        let mut rig = Rig::new(Shape::Pi, rows).await;
        rig.index();
        rig.step(&system, &tools).await;
        rig.hand_over(6).await;
        rig.step(&system, &tools).await;
        let base = window_of(&rig, rig.next() - 7);
        let select = params(mids(&[&mid(a), &mid(b)]), false, None);
        let (answer, _) = served(&rig, &select).await;
        let page: Vec<Entry> = serde_json::from_value(answer["entries"].clone()).unwrap();

        let full = entries(&rig).await;
        let first = full.iter().find(|entry| entry.mid == mid(a)).unwrap();
        let second = full.iter().find(|entry| entry.mid == mid(b)).unwrap();
        assert!(second.ordinal < base.ordinal);
        assert_eq!(page.len(), 2);
        for (entry, expected) in [
            (first, "first result"),
            (second, second_result.unwrap_or("No result provided")),
            (&page[0], "first result"),
            (&page[1], second_result.unwrap_or("No result provided")),
        ] {
            let PartBody::Tool(tool) = &entry.parts[2].body else {
                panic!("missing tool part for {}", entry.mid);
            };
            assert_eq!(tool.output.as_deref(), Some(expected), "{}", entry.mid);
        }
    }
}

/// A host whose models differ in size: `small` has a small window, every other model a
/// large one. It serves only model limits.
struct SizedHost;

#[async_trait::async_trait]
impl crate::runner::host::Host for SizedHost {
    fn starts_sessions(&self) -> bool {
        true
    }
    async fn model_limits(
        &self,
        _key: &str,
        _session: &thalamus_harness::contract::SessionId,
        model: &crate::management::OpenModel,
    ) -> Result<Option<(u64, Option<u64>)>, crate::Error> {
        Ok(Some(if model.id == "small" {
            (8_000, Some(1_000))
        } else {
            (1_000_000, Some(32_000))
        }))
    }
    async fn launch(
        &self,
        _key: &str,
        _launch: &crate::runner::host::Launch,
        _stamp: Option<&subc_protocol::scope::ScopeStamp>,
    ) -> Result<crate::runner::host::Launched, Value> {
        unimplemented!("a sized host launches nothing")
    }
    async fn deliver(
        &self,
        _key: &str,
        _request: thalamus_harness::ledger::DeliveryRequest,
    ) -> Result<thalamus_harness::ledger::Receipt, thalamus_harness::contract::DeliverError> {
        unimplemented!("a sized host takes no prompt")
    }
    async fn prepare_ids(
        &self,
        _key: &str,
        _request: thalamus_harness::ledger::DeliveryRequest,
    ) -> Result<thalamus_harness::ledger::Receipt, thalamus_harness::contract::DeliverError> {
        unimplemented!("a sized host takes no prompt")
    }
    async fn interrupt(
        &self,
        _key: &str,
        _session: &thalamus_harness::contract::SessionId,
    ) -> Result<(), thalamus_harness::contract::InterruptError> {
        unimplemented!("a sized host runs nothing")
    }
    async fn message(
        &self,
        _key: &str,
        _session: &thalamus_harness::contract::SessionId,
        _mid: &str,
    ) -> Result<Option<Box<serde_json::value::RawValue>>, thalamus_harness::read_surface::ReadError>
    {
        unimplemented!("a sized host holds no messages")
    }
    async fn newest(
        &self,
        _key: &str,
        _session: &thalamus_harness::contract::SessionId,
    ) -> Result<Vec<Box<serde_json::value::RawValue>>, thalamus_harness::read_surface::ReadError>
    {
        unimplemented!("a sized host holds no messages")
    }
    async fn state(
        &self,
        _key: &str,
        _session: &thalamus_harness::contract::SessionId,
    ) -> Result<
        (
            crate::runner::host::HostState,
            Option<thalamus_harness::read_surface::Usage>,
        ),
        thalamus_harness::read_surface::ReadError,
    > {
        Ok((crate::runner::host::HostState::Idle, None))
    }
    async fn delete(&self, _key: &str, _session: &thalamus_harness::contract::SessionId) -> bool {
        unimplemented!("a sized host deletes nothing")
    }
    async fn stop(
        &self,
        _key: &str,
        _session: &thalamus_harness::contract::SessionId,
    ) -> Result<(), crate::Error> {
        unimplemented!("a sized host stops nothing")
    }
}

/// A send may name its run's model, and the host runs that model for the run (OpenCode 2
/// switches its session's model). The run's steps are sized by that model's limits, not
/// by the model the host reported at launch, which sizes them only while no run is live.
#[tokio::test]
async fn a_runs_steps_are_sized_by_the_model_it_runs_on() {
    use std::sync::atomic::Ordering;
    use std::sync::Arc;
    let f = super::super::tests::fixture();
    let owner = super::super::tests::owner();
    f.call(
        &owner,
        "session.send",
        serde_json::json!({"prompt": "hello there", "send_id": "first",
            "model": {"provider": "anthropic", "model": "claude-opus-5"}}),
    )
    .await
    .unwrap();
    // The stand-in's OpenCode 2 session, with a compaction provider, on the sized host.
    let key = owner.session_ref().unwrap();
    let mut session = f.runner.session(&key).unwrap().unwrap();
    session.key = "sized-host".into();
    session.host_model = Some(crate::management::OpenModel {
        provider: "anthropic".into(),
        id: "claude-opus-5".into(),
    });
    session.compaction = Some(crate::neutral::session::Item {
        provider: "magic-context".into(),
        preset: "head".into(),
        params: Default::default(),
        composition: Default::default(),
    });
    f.runner
        .store
        .write(&key, |tx| tx.put_session(&session, 1_000_000))
        .unwrap();
    let tick = f.clock.clone();
    let runner = super::super::Runner::with_hosts_and_clock(
        f.store.clone(),
        crate::high_water::test_handle(&f.store),
        f.ledger.clone(),
        std::collections::BTreeMap::from([(
            crate::runner::host::OPENCODE2.to_owned(),
            Arc::new(SizedHost) as Arc<dyn crate::runner::host::Host>,
        )]),
        None,
        Arc::new(move || tick.load(Ordering::SeqCst)),
    )
    .unwrap();
    let sized = || async {
        let session = runner.session(&key).unwrap().unwrap();
        let facts = runner.compaction_facts(&session).await.unwrap().unwrap();
        (
            serde_json::to_value(&facts.model).unwrap().to_string(),
            facts.context_window,
        )
    };
    let (model, window) = sized().await;
    assert!(model.contains("claude-opus-5"), "{model}");
    assert_eq!(window, 1_000_000, "no run is live: the host's model");

    // A run on the small model, as a send naming it starts one.
    let mut run: super::super::RunRecord = f
        .runner
        .store
        .read(&owner.session_ref().unwrap(), |tx| {
            Ok(tx
                .live_runs::<super::super::RunRecord>()?
                .into_iter()
                .next())
        })
        .unwrap()
        .expect("the first send started a run");
    run.lineage = session.lineage.clone();
    run.model = Some(thalamus_harness::ledger::RunModel {
        provider: "anthropic".into(),
        model: "small".into(),
        variant: None,
    });
    runner
        .store
        .write(&key, |tx| tx.put_run(&run.run_id, &run))
        .unwrap();
    let (model, window) = sized().await;
    assert!(model.contains("small"), "{model}");
    assert_eq!(window, 8_000, "the run's own model");
}

#[tokio::test]
async fn routed_limits_size_compaction_and_carry_until_the_model_changes() {
    use crate::runner::{host, run_params::RoutedLimits, stand_in, RunRecord, Runner};
    use std::sync::Arc;

    let f = stand_in::fixture();
    let owner = stand_in::owner();
    let key = owner.session_ref().unwrap();
    let model = json!({"provider":"anthropic","model":"small"});
    f.call(
        &owner,
        "session.send",
        json!({"prompt":"size me", "send_id":"first", "model":model}),
    )
    .await
    .unwrap();
    let runner = Runner::with_hosts_and_clock(
        f.store.clone(),
        crate::high_water::test_handle(&f.store),
        f.ledger.clone(),
        std::collections::BTreeMap::from([(
            host::OPENCODE2.to_owned(),
            Arc::new(SizedHost) as Arc<dyn host::Host>,
        )]),
        None,
        Arc::new(|| 10_000),
    )
    .unwrap();
    let mut session = runner.session(&key).unwrap().unwrap();
    session.compaction = Some(crate::neutral::session::Item {
        provider: "magic-context".into(),
        preset: "head".into(),
        params: Default::default(),
        composition: Default::default(),
    });
    session
        .head_selection
        .host_switched("anthropic", "small", None, 1);
    runner
        .store
        .write(&key, |tx| tx.put_session(&session, 1))
        .unwrap();
    runner.freeze_run_limits(&key, Some(69_000), None);

    let facts = || async {
        let session = runner.session(&key).unwrap().unwrap();
        let facts = runner.compaction_facts(&session).await.unwrap().unwrap();
        (facts.context_window, facts.output_reserve)
    };
    let mut run: RunRecord = runner
        .store
        .read(&key, |tx| Ok(tx.live_runs::<RunRecord>()?.remove(0)))
        .unwrap();
    run.model = Some(serde_json::from_value(model).unwrap());
    run.started_at = Some(2);
    let save = |run: &RunRecord| {
        runner
            .store
            .write(&key, |tx| tx.put_run_state(&run.run_id, run))
            .unwrap()
    };
    save(&run);
    assert_eq!(
        facts().await,
        (8_000, 1_000),
        "without routing, use host figures"
    );
    run.routed_limits = Some(RoutedLimits {
        context_tokens: Some(1_200),
        output_tokens: None,
    });
    save(&run);
    assert_eq!(
        facts().await,
        (1_200, 600),
        "missing routed output keeps the host reserve rule"
    );
    run.routed_limits = Some(RoutedLimits {
        context_tokens: None,
        output_tokens: Some(81_000),
    });
    save(&run);
    assert_eq!(
        facts().await,
        (8_000, 69_000),
        "missing routed context uses the host window"
    );
    run.routed_limits.as_mut().unwrap().context_tokens = Some(100_000);
    save(&run);
    assert_eq!(
        facts().await,
        (100_000, 69_000),
        "the caller cap is exact, even above half the window"
    );

    run.state = "cancelled".into();
    save(&run);
    assert_eq!(
        facts().await,
        (100_000, 69_000),
        "between runs on the same model"
    );
    assert_eq!(runner.step_limits(&key).unwrap()["output_exact"], true);
    let mut session = runner.session(&key).unwrap().unwrap();
    assert!(session
        .head_selection
        .host_switched("anthropic", "small", Some("high"), 3));
    runner
        .store
        .write(&key, |tx| tx.put_session(&session, 3))
        .unwrap();
    assert_eq!(
        facts().await,
        (100_000, 69_000),
        "an effort change keeps the model's limit"
    );
    let switch = session.head_selection.model_switched_at_ms.take();
    runner
        .store
        .write(&key, |tx| tx.put_session(&session, 3))
        .unwrap();
    assert_eq!(
        facts().await,
        (8_000, 1_000),
        "an older record uses the selection timestamp conservatively"
    );
    session.head_selection.model_switched_at_ms = switch;
    runner
        .store
        .write(&key, |tx| tx.put_session(&session, 3))
        .unwrap();
    // The next run's first surface can arrive before its account admission.
    let mut next = run.clone();
    next.run_id = "next".into();
    next.state = "pending".into();
    next.routed_limits = None;
    save(&next);
    assert_eq!(
        runner.step_limits(&key).unwrap()["max_output_tokens"],
        69_000
    );
    assert_eq!(runner.step_limits(&key).unwrap()["output_exact"], true);
    next.state = "cancelled".into();
    save(&next);

    let mut session = runner.session(&key).unwrap().unwrap();
    assert!(session
        .head_selection
        .host_switched("anthropic", "large", None, 4));
    runner
        .store
        .write(&key, |tx| tx.put_session(&session, 4))
        .unwrap();
    assert_eq!(
        facts().await,
        (1_000_000, 32_000),
        "the new model uses host figures"
    );
    assert!(runner
        .step_limits(&key)
        .unwrap()
        .get("output_exact")
        .is_none());
    assert!(session
        .head_selection
        .host_switched("anthropic", "small", None, 5));
    runner
        .store
        .write(&key, |tx| tx.put_session(&session, 5))
        .unwrap();
    assert_eq!(
        facts().await,
        (8_000, 1_000),
        "switching back doesn't revive a past admission"
    );
}

#[tokio::test]
async fn priority_changes_ride_once_in_each_direction_at_the_chosen_level() {
    use super::rig::{Rig, Shape};
    use crate::runner::{service_tier::ServiceTier, stand_in, RunRecord};
    use serde_json::json;
    for shape in [Shape::Opencode2, Shape::Pi] {
        let mut rig = Rig::new(shape, shape.turns(1, 1, 1, 10_000_000)).await;
        rig.mc
            .unrecorded
            .store(false, std::sync::atomic::Ordering::Relaxed);
        let f = stand_in::fixture();
        let owner = stand_in::owner();
        f.call(
            &owner,
            "session.send",
            json!({"prompt":"start", "send_id":"first",
            "model":{"provider":"openai", "model":"gpt-5.5", "variant":"high"}}),
        )
        .await
        .unwrap();
        let mut run = f
            .runner
            .store
            .read(&owner.session_ref().unwrap(), |tx| {
                Ok(tx.live_runs::<RunRecord>()?.remove(0))
            })
            .unwrap();
        run.lineage = rig.runner.session(&rig.key).unwrap().unwrap().lineage;
        run.effort_change_cache = Some(true);
        let save = |rig: &Rig, run: &RunRecord| {
            rig.runner
                .store
                .write(&rig.key, |tx| tx.put_run(&run.run_id, run))
                .unwrap();
        };
        save(&rig, &run);
        rig.set_up("Frozen system text.", "[]").await;
        run.requested_tier = ServiceTier::Ultrafast;
        for (i, chosen) in [ServiceTier::Fast, ServiceTier::Standard]
            .into_iter()
            .enumerate()
        {
            run.applied_tier = Some(chosen);
            save(&rig, &run);
            rig.advance(1);
            assert_eq!(rig.runner.run_start_asks(&rig.key), Some("tier_change"));
            rig.step("Frozen system text.", "[]").await;
            assert_ne!(rig.runner.run_start_asks(&rig.key), Some("tier_change"));
            rig.step("Frozen system text.", "[]").await;
            let calls = rig.mc.calls_to("compaction.ride");
            assert_eq!(calls.len(), i + 1);
            let params = &calls[i]["params"];
            assert_eq!(params["causes"], json!(["tier_change"]));
            assert_eq!(
                params["conditions"]["model"].get("service_tier"),
                (i == 0).then_some(&json!("priority"))
            );
            if std::env::var_os("THALAMUS_PRIORITY_SAMPLES").is_some() {
                println!(
                    "PRIORITY {} {i} {}",
                    shape.harness(),
                    json!({"method":"compaction.ride", "params":params})
                );
            }
            if i == 0 {
                rig.restart();
                rig.step("Frozen system text.", "[]").await;
                assert_eq!(rig.mc.calls_to("compaction.ride").len(), 1);
            }
        }
    }
}

#[tokio::test]
async fn effort_change_wire_setup_and_ride_report_the_run_variant() {
    use super::rig::{Rig, Shape};
    use crate::runner::{stand_in, RunRecord};
    use serde_json::json;
    use std::sync::atomic::Ordering;
    let shape = Shape::Opencode2;
    let mut rig = Rig::new(shape, shape.turns(1, 1, 1, 10_000_000)).await;
    rig.mc.unrecorded.store(false, Ordering::Relaxed);
    let f = stand_in::fixture();
    let owner = stand_in::owner();
    f.call(
        &owner,
        "session.send",
        json!({"prompt":"start", "send_id":"first",
        "model":{"provider":"anthropic", "model":"claude-opus-5", "variant":"low"}}),
    )
    .await
    .unwrap();
    let mut run = f
        .runner
        .store
        .read(&owner.session_ref().unwrap(), |tx| {
            Ok(tx.live_runs::<RunRecord>()?.remove(0))
        })
        .unwrap();
    run.lineage = rig.runner.session(&rig.key).unwrap().unwrap().lineage;
    run.effort_change_cache = Some(false);
    rig.runner
        .store
        .write(&rig.key, |tx| tx.put_run(&run.run_id, &run))
        .unwrap();
    rig.set_up("Frozen system text.", "[]").await;
    run.model.as_mut().unwrap().variant = Some("high".into());
    rig.runner
        .store
        .write(&rig.key, |tx| tx.put_run(&run.run_id, &run))
        .unwrap();
    rig.advance(1);
    assert_eq!(rig.runner.run_start_asks(&rig.key), Some("effort_change"));
    rig.step("Frozen system text.", "[]").await;

    let setup_bytes = rig.mc.setup_bodies.lock().unwrap().first().unwrap().clone();
    let setup: Value = serde_json::from_slice(&setup_bytes).unwrap();
    assert_eq!(setup["params"]["model"]["variant"], "low");
    let calls = rig.mc.calls_to("compaction.ride");
    assert_eq!(calls.len(), 1);
    let params = &calls[0]["params"];
    assert_eq!(params["causes"], json!(["effort_change"]));
    assert_eq!(params["conditions"]["model"]["variant"], "high");
    if std::env::var_os("THALAMUS_EFFORT_CHANGE_SAMPLES").is_some() {
        println!("setup.json {}", String::from_utf8(setup_bytes).unwrap());
        println!(
            "ride.json {}",
            json!({"method":"compaction.ride", "params":params})
        );
    }
}
