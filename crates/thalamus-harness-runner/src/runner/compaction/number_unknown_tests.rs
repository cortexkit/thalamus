//! History whose part numbers can't be placed, and reads before the window that fail.
//!
//! A session whose count down from its window misses its check has that history fixed as
//! a stretch with unknown numbers (`store::number_unknown`). A provider that declared it
//! takes such entries reads its pages with the entries' numbered parts carrying no number
//! and the entries marked; any other provider is refused `numbers_unknown`; a read naming
//! one of those numbers is refused by name; a view cutting before the stretch is refused
//! `cut_before_numbers`. Rows the walk wrote below the window are never served before
//! its count passed its check. A read before the window that can't read what it needs is
//! refused `transient` with its cause, never answered from the whole transcript; one the
//! store or host failed is tried again in the background and wakes its provider once.

use std::sync::atomic::Ordering;
use std::time::Duration;

use cortexkit_role_compaction::read::Entry;
use serde_json::{json, Value};

use super::number_reads_tests::{after, base, far_session, far_session_with, params, read, whole};
use super::number_wake_tests::{record_notices, sent, Bodies};
use super::rig::{Rig, Shape};
use crate::runner::store::number_unknown::{Kind, Stretch};

/// A session whose rows from its window up are all 7 too high, so counting its old
/// messages down from the window gives its first numbered part 8: once filled, its
/// history below the window is a stretch with unknown numbers.
async fn missed_session(shape: Shape) -> Rig {
    let rig = far_session(shape, 150).await;
    miss_and_fill(&rig).await;
    rig
}

async fn miss_and_fill(rig: &Rig) {
    let rows = rig
        .runner
        .store
        .read(&rig.key, |tx| tx.message_number_rows())
        .unwrap();
    rig.runner
        .store
        .write(&rig.key, |tx| {
            for (ordinal, _, numbers) in &rows {
                if let Some((low, high)) = numbers {
                    tx.alter_message_numbers(Some((*ordinal, Some((low + 7, high + 7)))))?;
                }
            }
            Ok(())
        })
        .unwrap();
    rig.runner.number_fills().gate.allow(None);
    rig.runner.fill_numbers_now(&rig.key).await;
}

fn stretches(rig: &Rig) -> Vec<Stretch> {
    let lineage = rig.runner.session(&rig.key).unwrap().unwrap().lineage;
    rig.runner
        .store
        .read(&rig.key, |tx| tx.numbers_unknown(&lineage))
        .unwrap()
}

/// The sample set Magic Context decodes: each body as the runner writes it (an answer as
/// its JSON, a refusal as the module's frame loop writes one, `wire::refusal_frame`). A
/// run with `THALAMUS_WRITE_NUMBERS_UNKNOWN_V1` set writes the files; every other run
/// requires the committed ones byte for byte.
fn pin(name: &str, body: &Value) {
    let dir = std::path::Path::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../thalamus-harness-module"
    ))
    .join("test-vectors/numbers-unknown-v1");
    let bytes = serde_json::to_vec(body).unwrap();
    if std::env::var_os("THALAMUS_WRITE_NUMBERS_UNKNOWN_V1").is_some() {
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join(name), &bytes).unwrap();
        return;
    }
    let pinned = std::fs::read(dir.join(name))
        .unwrap_or_else(|error| panic!("the sample {name} isn't committed: {error}"));
    assert_eq!(
        String::from_utf8_lossy(&pinned),
        String::from_utf8_lossy(&bytes),
        "the body of {name} changed; publish a new sample set instead"
    );
}

fn declare(rig: &Rig) {
    rig.compaction()
        .sessions
        .set_numbers_unknown_declared_for_test(&rig.key, true);
}

/// `answer`, a page the whole transcript gave, as it is served when every entry holding
/// a numbered part lies in a stretch with unknown numbers: its parts without numbers, its
/// checksum over the parts as served, the entry marked.
fn marked_page(mut answer: Value) -> Value {
    for served in answer["entries"].as_array_mut().unwrap() {
        let numbered = served["parts"]
            .as_array()
            .unwrap()
            .iter()
            .any(|part| part.get("tag").is_some());
        if !numbered {
            continue;
        }
        let mut entry: Entry = serde_json::from_value(served.clone()).unwrap();
        for part in &mut entry.parts {
            part.tag = None;
        }
        entry.digest = cortexkit_role_compaction::read::entry_digest(
            entry.role.clone(),
            entry.notice.as_ref(),
            &entry.parts,
        );
        entry.numbers_unknown = true;
        *served = serde_json::to_value(&entry).unwrap();
    }
    answer
}

/// Take the token counts out of `page`'s parts, answering them in order.
fn uncounted(page: &mut Value) -> Vec<u64> {
    let mut counts = Vec::new();
    for entry in page["entries"].as_array_mut().unwrap() {
        for part in entry["parts"].as_array_mut().unwrap() {
            if let Some(tokens) = part.as_object_mut().unwrap().remove("tokens") {
                counts.push(tokens["count"].as_u64().unwrap());
            }
        }
    }
    counts
}

/// The count missing its check makes the history below the window one stretch, fixed in
/// the store; a declaring provider's page of it is the whole transcript's page with its
/// entries marked, read without the whole transcript.
async fn an_unknown_stretch_is_served_marked_to_a_declaring_provider(shape: Shape) {
    let rig = missed_session(shape).await;
    let cut = base(&rig);
    let stretches = stretches(&rig);
    assert_eq!(stretches.len(), 1, "{stretches:?}");
    let stretch = &stretches[0];
    assert_eq!(stretch.kind, Kind::Down);
    assert_eq!(stretch.cause, "count_missed");
    assert_eq!(stretch.low, 0);
    assert!(stretch.high > 0, "{stretch:?}");
    assert_eq!(rig.runner.numbers_unfillable(), 1);
    declare(&rig);
    let page = params(after(20, 5), true);
    let (answer, cost) = read(&rig, &page).await;
    let answer = answer.unwrap_or_else(|refusal| panic!("the page was refused: {refusal:?}"));
    assert_eq!(cost.whole, 0, "{cost:?}");
    let entries = answer["entries"].as_array().unwrap();
    assert!(
        entries.iter().any(|entry| entry["numbers_unknown"] == true),
        "{answer}"
    );
    assert!(entries
        .iter()
        .all(|entry| entry["ordinal"].as_u64().unwrap() <= cut.ordinal));
    // A part's token count is of the part as the model would see it, and a marked part
    // shows no number in front of its text, so its count is lower than the whole read's;
    // everything else is the whole read's, marked.
    let expected = marked_page(whole(&rig, &page).await);
    let (mut served, mut expected_counted) = (answer.clone(), expected.clone());
    let (counted, whole_counted) = (uncounted(&mut served), uncounted(&mut expected_counted));
    super::number_reads_tests::same_bytes("a page of unknown numbers", &served, &expected_counted);
    assert!(counted
        .iter()
        .zip(&whole_counted)
        .all(|(served, whole)| served <= whole));
    assert!(counted
        .iter()
        .zip(&whole_counted)
        .any(|(served, whole)| served < whole));
    // Asked again, the same bytes.
    let (again, _) = read(&rig, &page).await;
    assert_eq!(again.unwrap(), answer);
    if shape.harness() == crate::runner::host::OPENCODE2 {
        pin("page-with-marked-entries.json", &answer);
    }
}

#[tokio::test]
async fn opencode2_an_unknown_stretch_is_served_marked_to_a_declaring_provider() {
    an_unknown_stretch_is_served_marked_to_a_declaring_provider(Shape::Opencode2).await;
}

#[tokio::test]
async fn pi_an_unknown_stretch_is_served_marked_to_a_declaring_provider() {
    an_unknown_stretch_is_served_marked_to_a_declaring_provider(Shape::Pi).await;
}

#[tokio::test]
async fn claude_code_an_unknown_stretch_is_served_marked_to_a_declaring_provider() {
    an_unknown_stretch_is_served_marked_to_a_declaring_provider(Shape::ClaudeCode).await;
}

/// To a provider that didn't declare it takes entries without their numbers, a page of
/// the stretch is refused `numbers_unknown` with no detail (compaction contract W5.4),
/// without reading the whole transcript.
#[tokio::test]
async fn an_unknown_stretch_is_refused_to_a_provider_that_did_not_declare() {
    let rig = missed_session(Shape::Opencode2).await;
    let (answer, cost) = read(&rig, &params(after(20, 5), false)).await;
    let refusal = answer.expect_err("a page of unknown numbers was answered");
    assert_eq!(refusal.code, "numbers_unknown", "{refusal:?}");
    assert_eq!(refusal.detail, None, "{refusal:?}");
    assert_eq!(cost.whole, 0, "{cost:?}");
    pin(
        "undeclared-page-refused.json",
        &serde_json::to_value(&refusal).unwrap(),
    );
}

/// A read naming a number of the stretch is refused whole, `numbers_unknown`, naming the
/// numbers of the stretch it named, whether or not the provider declared.
#[tokio::test]
async fn a_tags_read_naming_an_unknown_number_is_refused_by_name() {
    let rig = missed_session(Shape::Opencode2).await;
    declare(&rig);
    let above = base(&rig).checkpoint + 1;
    let tags = json!({"select": {"by": "tags", "tags": [3, above]}, "detail": "compact"});
    let (answer, cost) = read(&rig, &tags).await;
    let refusal = answer.expect_err("a read of unknown numbers was answered");
    assert_eq!(refusal.code, "numbers_unknown", "{refusal:?}");
    assert_eq!(refusal.detail, Some(json!({"tags": [3]})), "{refusal:?}");
    assert_eq!(cost.whole, 0, "{cost:?}");
    pin(
        "tags-read-refused.json",
        &serde_json::to_value(&refusal).unwrap(),
    );
}

/// A view handed over that cuts before the newest message of the stretch holding a
/// numbered part is refused `cut_before_numbers`, naming that message; one cutting
/// through it is accepted.
#[tokio::test]
async fn a_view_cutting_before_unknown_numbers_is_refused() {
    use cortexkit_role_compaction::view::{Edit, EditOp, View};
    let mut rig = missed_session(Shape::Opencode2).await;
    let through = stretches(&rig)[0].through_mid.clone().unwrap();
    let earlier = rig.host.rows.lock().unwrap()[10]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let hand_over = |version: u64, cut: String| {
        let view = View::seal(
            version,
            vec![Edit::new(version, EditOp::Cut { through: cut })],
        );
        json!({"view": view})
    };
    rig.version += 1;
    let answer = rig
        .runner
        .compaction_serve(
            &rig.provider,
            cortexkit_role_compaction::ops::SESSION_APPLY_VIEW,
            hand_over(rig.version, earlier),
        )
        .await
        .unwrap();
    let text = answer.to_string();
    assert!(text.contains("cut_before_numbers"), "{answer}");
    assert!(text.contains(&through), "{answer}");
    pin("view-cut-before-numbers.json", &answer);
    rig.version += 1;
    let answer = rig
        .runner
        .compaction_serve(
            &rig.provider,
            cortexkit_role_compaction::ops::SESSION_APPLY_VIEW,
            hand_over(rig.version, through),
        )
        .await
        .unwrap();
    assert_eq!(answer["answer"], "accepted", "{answer}");
}

/// Rows the walk down wrote below the window are not served before its count passed its
/// check: a read of them waits for the fill and, with the fill held, is refused as one
/// to ask again rather than answered from numbers the check may yet discard.
#[tokio::test]
async fn rows_whose_count_is_not_checked_yet_are_not_served() {
    let rig = far_session(Shape::Opencode2, 150).await;
    *rig.runner.number_fills().wait.lock().unwrap() = Some(Duration::from_millis(300));
    let cut = base(&rig).ordinal;
    rig.runner.number_fills().gate.allow(Some(1));
    rig.runner
        .queue_number_fill(&rig.key, super::number_fill::Priority::Background);
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        let rows = rig
            .runner
            .store
            .read(&rig.key, |tx| tx.message_number_rows())
            .unwrap();
        if rows.iter().any(|(ordinal, _, _)| *ordinal + 6 < cut) {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the fill took no step"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        !rig.runner
            .store
            .read(&rig.key, |tx| tx.number_fill_state())
            .unwrap()
            .unwrap()
            .checked
    );
    let page = params(after(cut - 6, 3), false);
    let (answer, cost) = read(&rig, &page).await;
    let refusal = answer.expect_err("rows not checked yet were served");
    assert_eq!(refusal.code, super::TRANSIENT, "{refusal:?}");
    assert_eq!(refusal.detail.unwrap()["cause"], super::INDEX_FILLING);
    assert_eq!(cost.whole, 0, "{cost:?}");
    rig.runner.number_fills().gate.allow(None);
    rig.runner.until_number_fill_idle(&rig.key).await;
    let (answer, _) = read(&rig, &page).await;
    answer.unwrap_or_else(|refusal| panic!("the checked page was refused: {refusal:?}"));
}

/// A session filled, with its provider's notices recorded and the first wait of a read
/// tried again shortened.
async fn filled_session(notices: &Bodies) -> Rig {
    let rig = far_session_with(Shape::Opencode2, 150, |rig| record_notices(rig, notices)).await;
    rig.runner.number_fills().gate.allow(None);
    rig.runner.fill_numbers_now(&rig.key).await;
    rig.runner
        .read_retries
        .set_first_wait(Duration::from_millis(200));
    rig.runner.compaction_notify(&rig.key).await.unwrap();
    rig
}

async fn until_sent(notices: &Bodies, count: usize) {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while sent(notices) < count {
        assert!(std::time::Instant::now() < deadline, "no notice went");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// A host that can't be read refuses a page before the window `transient`, cause
/// `read_failed`, without reading the whole transcript; the runner tries the read again
/// and, once the host answers, sends the provider exactly one notice.
#[tokio::test]
async fn a_read_the_host_failed_is_refused_and_wakes_its_provider_once_it_can_be_read() {
    let notices = Bodies::default();
    let rig = filled_session(&notices).await;
    let before = sent(&notices);
    rig.host.messages_fail.store(true, Ordering::SeqCst);
    let (answer, cost) = read(&rig, &params(after(20, 5), false)).await;
    let refusal = answer.expect_err("a read the host failed was answered");
    assert_eq!(refusal.code, super::TRANSIENT, "{refusal:?}");
    assert_eq!(
        refusal.detail,
        Some(json!({"cause": super::READ_FAILED, "retry_after_ms": super::READ_FAILED_RETRY_MS})),
    );
    assert_eq!(cost.whole, 0, "{cost:?}");
    let health = rig.runner.read_refusals();
    assert_eq!(health["waiting"], 1, "{health}");
    assert_eq!(
        health["refused"]["the host's messages are unreadable"], 1,
        "{health}"
    );
    pin(
        "read-failed-refused.json",
        &serde_json::to_value(&refusal).unwrap(),
    );
    // Still failing: tried again, no notice.
    tokio::time::sleep(Duration::from_millis(700)).await;
    assert_eq!(sent(&notices), before);
    assert!(rig.runner.read_retries.attempts.load(Ordering::SeqCst) >= 1);
    rig.host.messages_fail.store(false, Ordering::SeqCst);
    until_sent(&notices, before + 1).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(sent(&notices), before + 1, "exactly one wake notice");
    assert_eq!(rig.runner.read_refusals()["waiting"], 0);
}

/// Five refused sessions share the module's two slots. Each retry reads one named
/// message, held at the host so all queued attempts have a chance to contend for them.
#[tokio::test]
async fn five_refused_sessions_run_at_most_two_retries_and_each_wakes_once() {
    use super::number_reads_tests::mids;
    use super::rig::{mid, surface};
    use std::sync::Arc;

    let notices = Bodies::default();
    let first = filled_session(&notices).await;
    first.mc.unrecorded.store(false, Ordering::SeqCst);
    let mut rigs = vec![first];
    let (system, tools) = surface();
    for n in 2..=5 {
        let mut sibling = rigs[0].sibling(&format!("s{n}"));
        sibling.index();
        sibling.step(&system, &tools).await;
        sibling
            .runner
            .compaction_notify(&sibling.key)
            .await
            .unwrap();
        rigs.push(sibling);
    }
    let notice_counts = || {
        let calls = rigs[0].mc.calls_to("compaction.notice");
        rigs.iter()
            .map(|rig| {
                calls
                    .iter()
                    .filter(|call| call["session"] == rig.provider.identity.session)
                    .count()
            })
            .collect::<Vec<_>>()
    };
    let before = notice_counts();
    let request = params(mids(&[&mid(2)]), false);
    rigs[0].host.messages_fail.store(true, Ordering::SeqCst);
    // Queue every refusal before any retry begins; the gate below holds the retries,
    // not the provider calls that establish their read_failed refusals.
    rigs[0]
        .runner
        .read_retries
        .set_first_wait(Duration::from_millis(300));
    for rig in &rigs {
        let refusal = read(rig, &request)
            .await
            .0
            .expect_err("the failed read was answered");
        assert_eq!(refusal.detail.unwrap()["cause"], super::READ_FAILED);
    }
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *rigs[0].host.message_gate.lock().unwrap() = Some(gate.clone());
    rigs[0].host.messages_fail.store(false, Ordering::SeqCst);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while rigs[0].host.messages_in_flight.load(Ordering::SeqCst) < 2 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "two retries never reached the host"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(rigs[0].host.messages_in_flight.load(Ordering::SeqCst), 2);
    assert_eq!(
        rigs[0].runner.read_retries.attempts.load(Ordering::SeqCst),
        2
    );
    assert_eq!(notice_counts(), before, "a blocked retry woke its provider");
    gate.add_permits(5);
    while rigs[0].runner.read_refusals()["waiting"] != 0
        || notice_counts() != before.iter().map(|n| n + 1).collect::<Vec<_>>()
    {
        assert!(
            tokio::time::Instant::now() < deadline,
            "five providers did not each wake once: {:?}",
            notice_counts()
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(
        rigs[0].host.most_messages_in_flight.load(Ordering::SeqCst),
        2
    );
    assert_eq!(
        rigs[0].runner.read_retries.attempts.load(Ordering::SeqCst),
        5
    );
    assert_eq!(
        notice_counts(),
        before.iter().map(|n| n + 1).collect::<Vec<_>>()
    );
    assert_eq!(rigs[0].host.messages_in_flight.load(Ordering::SeqCst), 0);
}

/// A session that writes after its read was refused gets the notice of that write and no
/// wake of its own: its waiting read is dropped.
#[tokio::test]
async fn a_session_that_wrote_after_a_refused_read_gets_no_wake() {
    let notices = Bodies::default();
    let rig = filled_session(&notices).await;
    rig.host.messages_fail.store(true, Ordering::SeqCst);
    let (answer, _) = read(&rig, &params(after(20, 5), false)).await;
    answer.expect_err("a read the host failed was answered");
    assert_eq!(rig.runner.read_refusals()["waiting"], 1);
    rig.runner.compaction_wrote(&rig.key);
    assert_eq!(rig.runner.read_refusals()["waiting"], 0);
    tokio::time::sleep(Duration::from_millis(500)).await;
    let after_write = sent(&notices);
    rig.host.messages_fail.store(false, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(1_000)).await;
    assert_eq!(
        sent(&notices),
        after_write,
        "a wake went after the session wrote"
    );
}

/// A message the index names that the host no longer holds refuses the read `transient`,
/// cause `index_mismatch`, with a ten-minute wait and no read tried again, without reading
/// the whole transcript; health counts the session.
#[tokio::test]
async fn a_message_the_host_no_longer_holds_refuses_the_read_as_a_mismatch() {
    let notices = Bodies::default();
    let rig = filled_session(&notices).await;
    let page = params(after(20, 5), false);
    let gone = whole(&rig, &page).await["entries"][1]["mid"]
        .as_str()
        .unwrap()
        .to_owned();
    rig.host
        .rows
        .lock()
        .unwrap()
        .retain(|row| row["id"] != gone.as_str());
    let (answer, cost) = read(&rig, &page).await;
    let refusal = answer.expect_err("a read of a message the host lost was answered");
    assert_eq!(refusal.code, super::TRANSIENT, "{refusal:?}");
    assert_eq!(
        refusal.detail,
        Some(json!({"cause": super::INDEX_MISMATCH, "retry_after_ms": 600_000})),
    );
    assert_eq!(cost.whole, 0, "{cost:?}");
    let health = rig.runner.read_refusals();
    assert_eq!(health["index_mismatch_sessions"], 1, "{health}");
    assert_eq!(health["waiting"], 0, "{health}");
    pin(
        "index-mismatch-refused.json",
        &serde_json::to_value(&refusal).unwrap(),
    );
}
