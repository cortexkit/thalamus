//! The part numbers the runner's index holds for each message
//! (`runner::store::message_numbers`) are the ones mapping the whole session gives it: on
//! OpenCode 2's rows, Pi's and Claude Code's, after a mixed history, after a cut, after an
//! undo that removes messages and new ones arrive, on a session moved here from another
//! host, and on a session taken in before the index held numbers, whose window then
//! writes them. Taking in one message reads no earlier body and asks the host nothing. A
//! row that differs from what mapping gives is logged and counted, once.

use serde_json::{json, Value};

use crate::runner::compaction::rig::{
    indexed_body as body, mid, pi_row, surface, taken, Rig, Shape,
};
use crate::runner::store::entries::{EntryInput, SourceCheckpoint};
use crate::runner::store::message_numbers::Numbers;

/// The history line the session moves to when its messages are first taken in.
const LINE: u64 = 100;
/// An entry the runner wrote itself after row `n`, which the host's transcript doesn't
/// hold, as an older build stored a send delivered with a tool result: its id and body.
fn runner_entry(shape: Shape, n: usize, at: u64) -> (String, String) {
    let id = format!("thalamus-send-{n}");
    let key = crate::runner::request_rides::RUNNER_ENTRY_KEY;
    let body = match shape {
        Shape::Opencode2 => {
            let mut row = json!({"id": id, "type": "user", "time": {"created": at},
                "text": "a send", "metadata": {}});
            row["metadata"][key] = json!(true);
            row
        }
        Shape::Pi => {
            let mut row = pi_row(
                n,
                at,
                json!({"role": "user", "content": [{"type": "text", "text": "a send"}],
                    "timestamp": at}),
            );
            row["id"] = json!(id);
            row[key] = json!(true);
            row
        }
        Shape::ClaudeCode => unreachable!("Claude Code's index holds no entry the runner wrote"),
    };
    (id, body.to_string())
}

/// Take the host's messages the index doesn't hold yet into it, with their bodies, the
/// way each host's intake hands them to the store, and after row `n` of each of
/// `runner_after` an entry the runner wrote itself. The first call moves the session to a
/// history line of its own, which then holds only these messages.
fn take_in(rig: &Rig, runner_after: &[usize]) {
    if rig
        .runner
        .session(&rig.key)
        .unwrap()
        .unwrap()
        .lineage_generation
        != LINE
    {
        let key = rig.key.clone();
        rig.rewrite(|session| {
            session.lineage_generation = LINE;
            session.lineage = crate::runner::lineage::lineage_id(&key, LINE);
        });
    }
    let shape = rig.shape;
    let rows = rig.host.rows.lock().unwrap().clone();
    let lineage = rig.runner.session(&rig.key).unwrap().unwrap().lineage;
    let profile = crate::compaction::serializer_profile(shape.harness()).unwrap();
    rig.runner
        .store
        .write(&rig.key, |tx| {
            tx.create_lineage(&lineage)?;
            // Each new entry's id, body, write time, role and origin.
            let mut written: Vec<(String, String, u64, String, &str)> = Vec::new();
            for (n, row) in rows.iter().enumerate() {
                let id = row["id"].as_str().unwrap();
                if !taken(shape, row) || tx.entry_ordinal(&lineage, id)?.is_some() {
                    continue;
                }
                let (raw, at, role) = body(shape, row);
                written.push((id.to_owned(), raw, at, role, "host"));
                if runner_after.contains(&n) {
                    let (id, raw) = runner_entry(shape, n, at);
                    written.push((id, raw, at, "user".to_owned(), "runner"));
                }
            }
            let inputs: Vec<EntryInput<'_>> = written
                .iter()
                .map(|(id, raw, at, role, origin)| EntryInput {
                    mid: id,
                    raw,
                    written_at: *at,
                    role,
                    parent_mid: None,
                    origin,
                    host_semantic_digest: "test",
                    entry_digest: "test",
                    run_id: None,
                    delivered_as: None,
                    anchor_mid: None,
                    tag_rendered: false,
                })
                .collect();
            tx.append_entries_as(profile, &lineage, &inputs, SourceCheckpoint::default())?;
            Ok(())
        })
        .unwrap();
}

/// Every row the index's numbers table holds for the session: ordinal, message, numbers.
fn rows(rig: &Rig) -> Vec<(u64, String, Numbers)> {
    rig.runner
        .store
        .read(&rig.key, |tx| tx.message_number_rows())
        .unwrap()
}

/// Each message's numbers as mapping the whole session gives them, in order.
async fn whole(rig: &Rig) -> Vec<(String, Numbers)> {
    let session = rig.runner.session(&rig.key).unwrap().unwrap();
    let (_, entries, _) = rig
        .runner
        .whole_transcript(&rig.key, &session)
        .await
        .unwrap();
    entries
        .iter()
        .map(|entry| (entry.mid.clone(), crate::runner::compaction::tagged(entry)))
        .collect()
}

/// Every message of the whole session has a row holding the numbers mapping the whole
/// session gives it, except the messages `unrowed` names, which have none; every other
/// row is an entry the runner wrote itself, with no number. Answers how many messages
/// were compared.
async fn rows_are_the_whole_reads(rig: &Rig, unrowed: &[String]) -> usize {
    let whole = whole(rig).await;
    let rows = rows(rig);
    let by_mid: std::collections::BTreeMap<&str, Numbers> = rows
        .iter()
        .map(|(_, mid, numbers)| (mid.as_str(), *numbers))
        .collect();
    assert_eq!(by_mid.len(), rows.len(), "one row per message: {rows:?}");
    assert!(
        whole.iter().any(|(_, numbers)| numbers.is_some()),
        "the session numbers parts"
    );
    let mut compared = 0;
    for (mid, numbers) in &whole {
        if unrowed.contains(mid) {
            assert_eq!(by_mid.get(mid.as_str()), None, "{mid} has no row yet");
        } else {
            assert_eq!(
                by_mid.get(mid.as_str()),
                Some(numbers),
                "{mid}: the row and the whole read's numbers"
            );
            compared += 1;
        }
    }
    for (ordinal, mid, numbers) in &rows {
        if !whole.iter().any(|(whole_mid, _)| whole_mid == mid) {
            assert!(
                mid.starts_with("thalamus-send-") && numbers.is_none(),
                "row {ordinal} names {mid}, no message of the session: {rows:?}"
            );
        }
    }
    compared
}

/// The messages of the whole session up to and including the one with id `through`.
async fn mids_through(rig: &Rig, through: &str) -> Vec<String> {
    let whole = whole(rig).await;
    let at = whole.iter().position(|(mid, _)| mid == through).unwrap();
    whole[..=at].iter().map(|(mid, _)| mid.clone()).collect()
}

/// A prompt with files: one sent as text, which takes a number, one as media, which
/// doesn't. Row `n`, written at `at`.
fn file_prompt(shape: Shape, n: usize, at: u64) -> Value {
    match shape {
        Shape::Opencode2 => json!({"id": mid(n), "type": "user", "time": {"created": at},
        "text": "look at these",
        "files": [
            {"mime": "image/png", "name": "a.png", "data": "aGVsbG8=",
                "source": {"type": "inline"}},
            {"mime": "text/plain", "name": "a.txt", "data": "aGVsbG8gdGhlcmU=",
                "source": {"type": "inline"}},
        ]}),
        Shape::Pi => pi_row(
            n,
            at,
            json!({"role": "user", "timestamp": at, "content": [
                {"type": "text", "text": "look at this"},
                {"type": "image", "data": "aGVsbG8=", "mimeType": "image/png"},
            ]}),
        ),
        Shape::ClaudeCode => json!({"id": mid(n), "type": "message", "role": "user",
            "message": {"role": "user", "content": [
                {"type": "text", "text": "look at this"},
                {"type": "image", "source": {"type": "base64", "media_type": "image/png",
                    "data": "aGVsbG8="}},
            ]},
            "time": {"created": at}}),
    }
}

/// A model step whose parts mostly take no number: an empty text, a call its provider ran
/// itself on OpenCode 2 (Pi and Claude Code have none), and reasoning; then one text.
fn sparse_step(shape: Shape, n: usize, at: u64) -> Vec<Value> {
    match shape {
        Shape::Opencode2 => vec![json!({"id": mid(n), "type": "assistant",
            "time": {"created": at, "completed": at + 1},
            "content": [
                {"type": "text", "text": ""},
                {"type": "reasoning", "text": "thinking it over"},
                {"type": "tool", "id": format!("call_{n}"), "name": "web_search",
                    "executed": true,
                    "state": {"status": "completed", "input": {"query": "numbers"},
                        "content": [{"type": "text", "text": "found"}]}},
                {"type": "text", "text": "done"},
            ],
            "tokens": {"input": 10, "output": 5, "reasoning": 0,
                "cache": {"read": 0, "write": 0}}})],
        Shape::Pi => vec![pi_row(
            n,
            at,
            json!({"role": "assistant", "stopReason": "stop", "timestamp": at,
                "content": [
                    {"type": "text", "text": ""},
                    {"type": "thinking", "thinking": "thinking it over"},
                    {"type": "text", "text": "done"},
                ],
                "usage": {"input": 10, "output": 5, "cacheRead": 0, "cacheWrite": 0}}),
        )],
        Shape::ClaudeCode => vec![json!({"id": mid(n), "type": "message", "role": "assistant",
            "message": {"role": "assistant", "content": [
                {"type": "text", "text": ""},
                {"type": "thinking", "thinking": "thinking it over", "signature": "sig"},
                {"type": "text", "text": "done"},
            ]},
            "time": {"created": at}, "model": "claude-opus-5",
            "usage": {"input_tokens": 10, "output_tokens": 5}})],
    }
}

/// A session of two turns of two tool steps each, a prompt with files, a step whose
/// parts mostly take no number, and one more turn; a send delivered with the result of
/// its first call; and, on OpenCode 2 and Pi, an entry the runner wrote itself after
/// that call. Its messages are taken in.
async fn mixed(shape: Shape) -> Rig {
    let mut rows = shape.turns(0, 2, 2, 1_000);
    let n = rows.len();
    rows.push(file_prompt(shape, n, 1_000 + n as u64));
    let n = rows.len();
    rows.extend(sparse_step(shape, n, 1_000 + n as u64));
    let n = rows.len();
    rows.extend(shape.turns(n, 1, 2, 1_000));
    let rig = Rig::new(shape, rows).await;
    rig.land_send("ride_1", 1);
    let runner_after: &[usize] = match shape {
        Shape::ClaudeCode => &[],
        _ => &[1],
    };
    take_in(&rig, runner_after);
    rig
}

async fn a_mixed_history_is_numbered_as_the_whole_read(shape: Shape) {
    let (system, tools) = surface();
    let mut rig = mixed(shape).await;
    let compared = rows_are_the_whole_reads(&rig, &[]).await;
    // The first request maps the whole session, which has no cut, and finds the index
    // agrees with it.
    rig.step(&system, &tools).await;
    rig.prompt();
    rig.reply();
    take_in(&rig, &[]);
    rig.step(&system, &tools).await;
    let after = rows_are_the_whole_reads(&rig, &[]).await;
    assert!(after > compared, "{compared} then {after}");
    assert_eq!(rig.runner.message_numbers_differ(), 0);
    println!("{shape:?}: {after} messages' rows equal the whole read's numbers");
}

#[tokio::test]
async fn opencode2_a_mixed_history_is_numbered_as_the_whole_read() {
    a_mixed_history_is_numbered_as_the_whole_read(Shape::Opencode2).await;
}

#[tokio::test]
async fn pi_a_mixed_history_is_numbered_as_the_whole_read() {
    a_mixed_history_is_numbered_as_the_whole_read(Shape::Pi).await;
}

#[tokio::test]
async fn claude_code_a_mixed_history_is_numbered_as_the_whole_read() {
    a_mixed_history_is_numbered_as_the_whole_read(Shape::ClaudeCode).await;
}

/// The window base a session's reads start after: its cut's message.
fn window_through(rig: &Rig) -> String {
    rig.compaction()
        .sessions
        .window_base(&rig.key)
        .unwrap()
        .expect("the view's cut starts a window")
        .through
}

async fn messages_after_a_cut_are_numbered_as_the_whole_read(shape: Shape) {
    let (system, tools) = surface();
    let mut rig = mixed(shape).await;
    rig.step(&system, &tools).await;
    rig.hand_over(6).await;
    rig.step(&system, &tools).await;
    rig.step(&system, &tools).await;
    window_through(&rig);
    for _ in 0..2 {
        rig.prompt();
        rig.reply();
        take_in(&rig, &[]);
        rig.step(&system, &tools).await;
    }
    let compared = rows_are_the_whole_reads(&rig, &[]).await;
    assert_eq!(rig.runner.message_numbers_differ(), 0);
    println!("{shape:?}: {compared} messages' rows equal the whole read's after a cut");
}

#[tokio::test]
async fn opencode2_messages_after_a_cut_are_numbered_as_the_whole_read() {
    messages_after_a_cut_are_numbered_as_the_whole_read(Shape::Opencode2).await;
}

#[tokio::test]
async fn pi_messages_after_a_cut_are_numbered_as_the_whole_read() {
    messages_after_a_cut_are_numbered_as_the_whole_read(Shape::Pi).await;
}

#[tokio::test]
async fn claude_code_messages_after_a_cut_are_numbered_as_the_whole_read() {
    messages_after_a_cut_are_numbered_as_the_whole_read(Shape::ClaudeCode).await;
}

/// An undo in place cuts the line's newest three messages: their rows go with them, and
/// the one new message after it counts on from the last row kept. Without the rows' cut,
/// two rows would still name removed messages.
async fn an_undo_deletes_the_rows_of_the_messages_it_removes(shape: Shape) {
    let (system, tools) = surface();
    let mut rig = mixed(shape).await;
    rig.step(&system, &tools).await;
    let session = rig.runner.session(&rig.key).unwrap().unwrap();
    let end = rig
        .runner
        .store
        .read(&rig.key, |tx| Ok(tx.entry_catalog(&session.lineage)?.end))
        .unwrap();
    let cut = crate::runner::store::truncate::LineCut {
        lineage: session.lineage.clone(),
        end,
        keep_end: end - 3,
    };
    let outcome = rig
        .runner
        .store
        .write(&rig.key, |tx| tx.truncate_line(&cut, 1_000_000))
        .unwrap();
    assert!(
        matches!(outcome, crate::runner::store::truncate::CutOutcome::Cut(_)),
        "{outcome:?}"
    );
    {
        let mut rows = rig.host.rows.lock().unwrap();
        let kept = rows.len() - 3;
        rows.truncate(kept);
    }
    rig.prompt();
    take_in(&rig, &[]);
    let compared = rows_are_the_whole_reads(&rig, &[]).await;
    let held = rows(&rig);
    assert_eq!(held.last().unwrap().0, end - 3, "{held:?}");
    rig.step(&system, &tools).await;
    assert_eq!(rig.runner.message_numbers_differ(), 0);
    println!("{shape:?}: after the undo, {compared} messages' rows equal the whole read's");
}

#[tokio::test]
async fn opencode2_an_undo_deletes_the_rows_of_the_messages_it_removes() {
    an_undo_deletes_the_rows_of_the_messages_it_removes(Shape::Opencode2).await;
}

#[tokio::test]
async fn pi_an_undo_deletes_the_rows_of_the_messages_it_removes() {
    an_undo_deletes_the_rows_of_the_messages_it_removes(Shape::Pi).await;
}

#[tokio::test]
async fn claude_code_an_undo_deletes_the_rows_of_the_messages_it_removes() {
    an_undo_deletes_the_rows_of_the_messages_it_removes(Shape::ClaudeCode).await;
}

/// A session moved here from another host whose provider's first view cuts at a model
/// step with a checkpoint above the positional numbers: the moved history keeps its
/// positional rows, the messages after the cut (one taken in before the view installed,
/// the rest after) are numbered from above the checkpoint, as the whole read numbers them.
/// The cut's own row is gone, as one below the window, until the fill of old part numbers
/// (held until then) numbers it by position.
async fn a_moved_session_counts_on_from_its_providers_checkpoint(shape: Shape, after: bool) {
    let (system, tools) = surface();
    let mut rig = mixed(shape).await;
    rig.runner.number_fills().gate.allow(Some(0));
    rig.step(&system, &tools).await;
    let rows = rig.host.rows.lock().unwrap().clone();
    let cut = (0..rows.len())
        .rev()
        .find(|&n| {
            rows[n]["type"] == "assistant"
                || rows[n]["role"] == "assistant"
                || rows[n]["message"]["role"] == "assistant"
        })
        .unwrap();
    let positional = whole(&rig)
        .await
        .iter()
        .find(|(id, _)| *id == mid(cut))
        .and_then(|(_, numbers)| *numbers)
        .unwrap()
        .1;
    rig.move_in(cut, positional + 500);
    if after {
        // A message after the cut, taken in before the view installs.
        rig.prompt();
        take_in(&rig, &[]);
    }
    rig.prompt();
    rig.step(&system, &tools).await;
    for _ in 0..2 {
        rig.reply();
        take_in(&rig, &[]);
        rig.step(&system, &tools).await;
        rig.prompt();
    }
    take_in(&rig, &[]);
    rig.step(&system, &tools).await;
    let whole = whole(&rig).await;
    let first_after = whole
        .iter()
        .skip_while(|(id, _)| *id != mid(cut))
        .skip(1)
        .find_map(|(_, numbers)| *numbers)
        .unwrap();
    assert_eq!(
        first_after.0,
        positional + 501,
        "numbered above the checkpoint"
    );
    let compared = rows_are_the_whole_reads(&rig, &[mid(cut)]).await;
    assert_eq!(rig.runner.message_numbers_differ(), 0);
    // The fill, held until here, then numbers the cut's message by position, as the
    // moved history's.
    rig.runner.number_fills().gate.allow(None);
    rig.runner.fill_numbers_now(&rig.key).await;
    assert_eq!(rows_are_the_whole_reads(&rig, &[]).await, compared + 1);
    println!("{shape:?}: a moved session's {compared} rows equal the whole read's");
}

#[tokio::test]
async fn opencode2_a_moved_session_counts_on_from_its_providers_checkpoint() {
    a_moved_session_counts_on_from_its_providers_checkpoint(Shape::Opencode2, false).await;
    a_moved_session_counts_on_from_its_providers_checkpoint(Shape::Opencode2, true).await;
}

#[tokio::test]
async fn pi_a_moved_session_counts_on_from_its_providers_checkpoint() {
    a_moved_session_counts_on_from_its_providers_checkpoint(Shape::Pi, false).await;
    a_moved_session_counts_on_from_its_providers_checkpoint(Shape::Pi, true).await;
}

#[tokio::test]
async fn claude_code_a_moved_session_counts_on_from_its_providers_checkpoint() {
    a_moved_session_counts_on_from_its_providers_checkpoint(Shape::ClaudeCode, false).await;
    a_moved_session_counts_on_from_its_providers_checkpoint(Shape::ClaudeCode, true).await;
}

/// A session taken in before the index held numbers has no rows. Its next message gets
/// none either, having none to follow, until a request maps the session's window, which
/// writes the window's rows; the messages after follow them. With no cut the window is
/// the whole session; with one, the messages up to the cut stay without rows until the
/// fill of old part numbers, held here until then, gives them theirs.
async fn a_session_from_before_the_numbers_is_written_from_its_window(shape: Shape) {
    let (system, tools) = surface();
    let mut rig = mixed(shape).await;
    rig.runner.number_fills().gate.allow(Some(0));
    let forget = |rig: &Rig| {
        rig.runner
            .store
            .write(&rig.key, |tx| tx.alter_message_numbers(None))
            .unwrap()
    };
    assert!(forget(&rig) > 0);
    rig.prompt();
    take_in(&rig, &[]);
    assert_eq!(rows(&rig), [], "no row to follow");
    rig.step(&system, &tools).await;
    rig.reply();
    take_in(&rig, &[]);
    let whole_session = rows_are_the_whole_reads(&rig, &[]).await;

    // Under a cut: only the window's messages get rows.
    rig.hand_over(6).await;
    rig.step(&system, &tools).await;
    rig.step(&system, &tools).await;
    let through = window_through(&rig);
    forget(&rig);
    rig.prompt();
    take_in(&rig, &[]);
    assert_eq!(rows(&rig), [], "no row to follow");
    rig.step(&system, &tools).await;
    rig.reply();
    take_in(&rig, &[]);
    let below = mids_through(&rig, &through).await;
    let window = rows_are_the_whole_reads(&rig, &below).await;
    assert_eq!(rig.runner.message_numbers_differ(), 0);
    // The fill then gives the messages below the cut theirs.
    rig.runner.number_fills().gate.allow(None);
    rig.runner.fill_numbers_now(&rig.key).await;
    let filled = rows_are_the_whole_reads(&rig, &[]).await;
    assert_eq!(filled, window + below.len());
    println!(
        "{shape:?}: {whole_session} rows written from a whole session, {window} from a window, {filled} after the fill"
    );
}

#[tokio::test]
async fn opencode2_a_session_from_before_the_numbers_is_written_from_its_window() {
    a_session_from_before_the_numbers_is_written_from_its_window(Shape::Opencode2).await;
}

#[tokio::test]
async fn pi_a_session_from_before_the_numbers_is_written_from_its_window() {
    a_session_from_before_the_numbers_is_written_from_its_window(Shape::Pi).await;
}

#[tokio::test]
async fn claude_code_a_session_from_before_the_numbers_is_written_from_its_window() {
    a_session_from_before_the_numbers_is_written_from_its_window(Shape::ClaudeCode).await;
}

/// A row that differs from what mapping gives its message is logged once, with both
/// pairs and no content, and counted in the module's health; later requests don't log it
/// again. A message with no row is no difference.
#[tokio::test]
async fn a_row_that_differs_from_the_mapped_numbers_is_logged_and_counted_once() {
    let (lines, _guard) = crate::logging::tests::Lines::of(&["message numbers differ"]);
    let (system, tools) = surface();
    let mut rig = mixed(Shape::Opencode2).await;
    let held = rows(&rig);
    let (ordinal, wrong, numbers) = held
        .iter()
        .find(|(_, _, numbers)| numbers.is_some())
        .cloned()
        .unwrap();
    let (low, high) = numbers.unwrap();
    rig.runner
        .store
        .write(&rig.key, |tx| {
            tx.alter_message_numbers(Some((ordinal, Some((low + 7, high + 7)))))
        })
        .unwrap();
    rig.step(&system, &tools).await;
    rig.prompt();
    rig.step(&system, &tools).await;
    assert_eq!(rig.runner.message_numbers_differ(), 1);
    let logged = lines.taken();
    assert_eq!(logged.len(), 1, "{logged:?}");
    assert_eq!(logged[0].target, "compaction");
    assert_eq!(
        logged[0].fields,
        crate::logging::tests::fields(&[
            ("session", rig.key.as_str()),
            ("mid", wrong.as_str()),
            ("mapped_low", &low.to_string()),
            ("mapped_high", &high.to_string()),
            ("stored_low", &(low + 7).to_string()),
            ("stored_high", &(high + 7).to_string()),
        ])
    );
}

/// Taking one new message in on a session whose index holds 2,000 messages reads no
/// earlier message's body and asks the host nothing: it reads the row before it.
#[tokio::test]
async fn taking_in_a_message_reads_no_earlier_body_and_asks_the_host_nothing() {
    let shape = Shape::Opencode2;
    let rig = Rig::new(shape, shape.turns(0, 500, 3, 1_000)).await;
    take_in(&rig, &[]);
    assert_eq!(rows(&rig).len(), 2_000);
    rig.prompt();
    let host_reads = rig.host.reads();
    let transcript_reads = rig
        .runner
        .transcript_reads
        .load(std::sync::atomic::Ordering::Relaxed);
    crate::runner::store::entries::take_visits();
    let row = rig.host.rows.lock().unwrap().last().unwrap().clone();
    let lineage = rig.runner.session(&rig.key).unwrap().unwrap().lineage;
    let (raw, at, role) = body(shape, &row);
    rig.runner
        .store
        .write(&rig.key, |tx| {
            tx.append_entries_as(
                crate::compaction::OPENCODE2_SERIALIZER_PROFILE,
                &lineage,
                &[EntryInput {
                    mid: row["id"].as_str().unwrap(),
                    raw: &raw,
                    written_at: at,
                    role: &role,
                    parent_mid: None,
                    origin: "host",
                    host_semantic_digest: "test",
                    entry_digest: "test",
                    run_id: None,
                    delivered_as: None,
                    anchor_mid: None,
                    tag_rendered: false,
                }],
                SourceCheckpoint::default(),
            )
        })
        .unwrap();
    let visits = crate::runner::store::entries::take_visits();
    assert_eq!(visits.body_rows, 0, "{visits:?}");
    assert_eq!(visits.written_rows, 1, "{visits:?}");
    assert_eq!(rig.host.reads(), host_reads);
    assert_eq!(
        rig.runner
            .transcript_reads
            .load(std::sync::atomic::Ordering::Relaxed),
        transcript_reads
    );
    let compared = rows_are_the_whole_reads(&rig, &[]).await;
    assert_eq!(compared, 2_001);
    println!("one message taken in after 2,000: {visits:?}, host reads {host_reads:?}");
}

/// Real Pi 1.5.0: after a plain turn and two turns that each call `bash`, every message the
/// runner took in from Pi's journal holds, in its index, the part numbers mapping the
/// whole session gives it, written as each was taken in.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN) and python3"]
async fn real_pi_the_index_numbers_each_message_as_the_whole_read() {
    use crate::pi_head::open::tests as pi;
    let f = pi::fixture();
    pi::provider(&f).tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "PROBE_TOOL"}]}),
    );
    let real = pi::start_real_pi(&f).await;
    let core = pi::head_binding(&real.session, "prefrontal-core");
    let runner = pi::runner(&f);
    let plan = pi::head_plan(false, false, false);
    let identity = crate::runner::plan::identity(plan.as_object().unwrap()).unwrap();
    pi::call_as(
        &runner,
        &core,
        "session.adopt",
        json!({"send_id": format!("adopt:{identity}"), "plan": plan}),
    )
    .await
    .unwrap();
    let prompts = [
        "Say hello.",
        "TOOL_TURN Run the probe.",
        "TOOL_TURN Run the probe again.",
    ];
    for (n, prompt) in prompts.iter().enumerate() {
        let started = pi::went_out(
            &runner,
            &core,
            &json!({"send_id": format!("numbers-{n}"), "prompt": prompt}),
        )
        .await;
        let status = crate::runner::tests::settle(&runner, &core, &started["run_id"], 120).await;
        assert_eq!(status["state"], "completed", "{status}");
    }
    let compared = runner
        .until_numbers_are_the_whole_reads(&core.session_ref().unwrap())
        .await;
    assert!(compared >= 6, "{compared} messages");
    println!("{compared} messages' index numbers equal the whole read's");
    drop(real);
}

/// Real Pi 1.5.0: after a plain turn and two turns that each call `bash`, the part-number
/// rows up to a cut halfway through the session are deleted; the fill reads those
/// messages' bodies back from Pi's journal and writes their rows again, and every page
/// below the cut, read as a provider's read before that window is, equals the whole
/// read's entries ([`crate::runner::Runner::pages_below_a_cut_are_the_whole_reads`]).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN) and python3"]
async fn real_pi_pages_below_a_cut_are_the_whole_reads_after_the_fill() {
    use crate::pi_head::open::tests as pi;
    let f = pi::fixture();
    pi::provider(&f).tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "PROBE_TOOL"}]}),
    );
    let real = pi::start_real_pi(&f).await;
    let core = pi::head_binding(&real.session, "prefrontal-core");
    let runner = pi::runner(&f);
    crate::runner::test_providers::attach_to_runner(
        &runner,
        &pi::store(&f),
        &std::sync::Arc::new(crate::runner::test_providers::Mc::default()),
    );
    let plan = pi::head_plan(false, false, false);
    let identity = crate::runner::plan::identity(plan.as_object().unwrap()).unwrap();
    pi::call_as(
        &runner,
        &core,
        "session.adopt",
        json!({"send_id": format!("adopt:{identity}"), "plan": plan}),
    )
    .await
    .unwrap();
    let prompts = [
        "Say hello.",
        "TOOL_TURN Run the probe.",
        "TOOL_TURN Run the probe again.",
    ];
    for (n, prompt) in prompts.iter().enumerate() {
        let started = pi::went_out(
            &runner,
            &core,
            &json!({"send_id": format!("fill-{n}"), "prompt": prompt}),
        )
        .await;
        let status = crate::runner::tests::settle(&runner, &core, &started["run_id"], 120).await;
        assert_eq!(status["state"], "completed", "{status}");
    }
    let session_ref = core.session_ref().unwrap();
    runner.until_numbers_are_the_whole_reads(&session_ref).await;
    let compared = runner
        .pages_below_a_cut_are_the_whole_reads(&session_ref, 2)
        .await
        .unwrap_or_else(|why| panic!("{why}"));
    assert!(compared >= 3, "{compared} entries below the cut");
    println!("{compared} entries below the cut equal the whole read's after the fill");
    drop(real);
}
