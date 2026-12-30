//! Durable references use the writing step's numbers, not a reader's current view.
use crate::runner::stand_in::{fixture, owner, Fixture};
use crate::runner::tests::*;
use cortexkit_role_llm_runner::output_refs as wire;

async fn setup() -> (Fixture, SessionRecord) {
    let f = fixture();
    f.call(&owner(), "session.send", send("input", "start"))
        .await
        .unwrap();
    let key = owner().session_ref().unwrap();
    f.handover_finished(&key).await;
    f.observe(&key).await;
    let mut session = f.runner.session(&key).unwrap().unwrap();
    session.render_tags = true;
    f.runner
        .store
        .write(&key, |tx| tx.put_session(&session, 1_000_000))
        .unwrap();
    (f, session)
}

pub fn key() -> String {
    owner().session_ref().unwrap()
}

/// The fixture's OpenCode 2 session, and its runner.
pub async fn opencode2_setup() -> (Fixture, Arc<Runner>, SessionRecord) {
    let (f, session) = setup().await;
    let runner = f.runner.clone();
    (f, runner, session)
}

/// A finished OpenCode 2 reply saying `text`.
fn reply(mid: &str, created: u64, text: &str) -> Value {
    json!({"id": mid, "type": "assistant",
        "time": {"created": created, "completed": created + 1},
        "content": [{"type": "text", "text": text}]})
}

/// Give the session's host `rows`, so it serves them when the runner reads them back.
pub fn hold(f: &Fixture, session: &SessionRecord, rows: &[&Value]) {
    let host = session.host.as_ref().unwrap();
    f.host
        .sessions
        .lock()
        .unwrap()
        .get_mut(&host.id.0)
        .unwrap()
        .rows
        .extend(rows.iter().map(|row| (*row).clone()));
}

/// Store `replies` as the OpenCode 2 driver's batch does, which notes in the same
/// transaction that each owes its references.
fn store_replies(runner: &Runner, session: &SessionRecord, replies: &[&Value]) {
    runner
        .store
        .write(&key(), |tx| {
            for reply in replies {
                crate::runner::output_refs::record(
                    tx,
                    session,
                    reply["id"].as_str().unwrap(),
                    reply,
                )?;
            }
            Ok(())
        })
        .unwrap();
}

fn descriptors(runner: &Runner, mid: &str) -> Vec<wire::Descriptor> {
    runner
        .store
        .snapshot(&key(), |tx| tx.output_ref_descriptors(mid))
        .unwrap()
}

fn owes(runner: &Runner) -> bool {
    runner
        .store
        .snapshot(&key(), |tx| tx.owes_output_refs())
        .unwrap()
}

/// The first set of `mid`, once something has written it: with no new message, only a
/// retry the runner runs by itself can.
async fn wait_for_set(runner: &Runner, mid: &str) -> wire::Descriptor {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    loop {
        if let Some(set) = descriptors(runner, mid).into_iter().next() {
            return set;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the references of {mid} were never recorded"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
}

/// A reply's references that fail to resolve when the reply comes in stay owed. The
/// runner tries them again by itself, with no new message, and resolves them against the
/// request that wrote the reply even once later requests have pushed that one out of the
/// few a session keeps.
#[tokio::test]
async fn references_a_failure_left_are_resolved_later_against_their_own_request() {
    use base64::Engine;
    let (f, runner, mut session) = opencode2_setup().await;
    let key = key();
    let source = json!({"id": "msg_source", "type": "assistant",
        "time": {"created": 900, "completed": 950},
        "content": [{"type": "tool", "id": "call_1", "name": "read", "state": {
            "status": "completed", "content": [{"type": "text", "text": "REFERENCED"}]}}]});
    let reply = reply("msg_reply", 1500, "See $$tc(7).");
    hold(&f, &session, &[&source, &reply]);
    // The request that wrote the reply showed the model number 7, the source's output.
    let compaction = runner.compaction().unwrap();
    compaction
        .sessions
        .rendered(
            &key,
            1000,
            Some(crate::neutral::views::Shown::new(vec![7], u64::MAX)),
            None,
        )
        .await
        .unwrap();
    crate::neutral::store::CompactionStore::open(f.store.clone())
        .unwrap()
        .record_numbers(&key, 1000, &[(7, "msg_source".into(), "0".into())])
        .unwrap();
    // The host isn't running when the reply comes in, so the output it names can't be
    // read: the reply is stored, its references are not.
    let host = session.host.take();
    runner
        .store
        .write(&key, |tx| tx.put_session(&session, 1_000_000))
        .unwrap();
    store_replies(&runner, &session, &[&reply]);
    runner
        .record_output_refs(&key, std::slice::from_ref(&reply))
        .await;
    assert!(descriptors(&runner, "msg_reply").is_empty());
    assert!(owes(&runner));
    for at in 0..20 {
        compaction
            .sessions
            .rendered(&key, 2000 + at, None, None)
            .await
            .unwrap();
    }
    assert_eq!(
        compaction
            .sessions
            .writing_request(&key, 1500)
            .await
            .unwrap(),
        None,
        "the writing request is still among those kept"
    );
    // The host runs again; nothing new comes in.
    session.host = host;
    runner
        .store
        .write(&key, |tx| tx.put_session(&session, 1_000_000))
        .unwrap();
    let set = wait_for_set(&runner, "msg_reply").await;
    let records = runner
        .store
        .snapshot(&key, |tx| tx.output_ref_records(&set.set_id))
        .unwrap()
        .unwrap();
    assert_eq!(records[0].state, "resolved");
    assert_eq!(records[0].call_key.as_deref(), Some("msg_source/call_1"));
    let read = runner
        .output_refs(
            &owner(),
            "session.output_ref_read",
            &json!({"ref_id": records[0].ref_id, "offset": 0, "length": 100}),
        )
        .unwrap();
    assert_eq!(
        read["data"],
        base64::engine::general_purpose::STANDARD.encode("REFERENCED")
    );
    assert!(!owes(&runner), "the finished work is still owed");
}

/// A reply names a number its request showed that no request had recorded: the request
/// gave it to a message it appended without asking the module, which records nothing.
/// The number names the part that holds it when the runner counts the session's messages
/// stored before the reply. A number held by a part stored after the reply, and a number
/// no part holds, resolve to nothing.
#[tokio::test]
async fn a_shown_number_with_no_record_names_the_part_counted_before_the_reply() {
    use crate::runner::compaction::rig::{surface, Rig, Shape};
    let shape = Shape::Opencode2;
    let (system, tools) = surface();
    let mut rig = Rig::new(shape, shape.turns(0, 2, 2, 1_000)).await;
    rig.index();
    // A request that asks: it records the numbers it shows, and shows every later one.
    rig.step(&system, &tools).await;
    let last = |rig: &Rig| {
        let rows = rig.host.rows.lock().unwrap();
        rows.last().unwrap()["id"].as_str().unwrap().to_owned()
    };
    // A reply with a tool result, appended by a request that did not ask; then the reply
    // under test; then another reply with a tool result, stored after it.
    rig.reply();
    let source = last(&rig);
    let created = rig.at_ms + 50;
    rig.push(reply("msg_reply", created, "pending"));
    rig.push(json!({"id": "msg_later", "type": "assistant",
        "time": {"created": created + 100, "completed": created + 150},
        "content": [{"type": "tool", "id": "call_later", "name": "bash", "state": {
            "status": "completed", "content": [{"type": "text", "text": "LATER"}]}}]}));
    rig.index();
    let (runner, key) = (rig.runner.clone(), rig.key.clone());
    let session = runner.session(&key).unwrap().unwrap();
    let (entries, _) = runner.compaction_entries(&key, &session).await.unwrap();
    // The tool result's number in each of the two replies, as the runner counts them.
    let tool_number = |mid: &str| {
        let entry = entries
            .iter()
            .find(|entry| entry.mid == mid)
            .unwrap_or_else(|| panic!("{mid} isn't among the session's entries"));
        let tool = entry
            .parts
            .iter()
            .rev()
            .find_map(|part| part.tag.map(|tag| (tag, part.id.clone())));
        tool.unwrap_or_else(|| panic!("{mid} has no numbered part"))
    };
    let ((before, _), (after, _)) = (tool_number(&source), tool_number("msg_later"));
    let compaction = runner.compaction().unwrap();
    assert_eq!(
        compaction.sessions.numbered(&key, before, created).unwrap(),
        None,
        "no request recorded the number"
    );
    let text = format!("See $$tc({before}), $$tc({after}) and $$tc(999999).");
    let reply = reply("msg_reply", created, &text);
    runner
        .store
        .write(&key, |tx| {
            crate::runner::output_refs::record(tx, &session, "msg_reply", &reply)
        })
        .unwrap();
    runner
        .record_output_refs(&key, std::slice::from_ref(&reply))
        .await;
    let sets = runner
        .store
        .snapshot(&key, |tx| tx.output_ref_descriptors("msg_reply"))
        .unwrap();
    let set = sets.first().expect("the reply's references were recorded");
    let records = runner
        .store
        .snapshot(&key, |tx| tx.output_ref_records(&set.set_id))
        .unwrap()
        .unwrap();
    let states: Vec<&str> = records.iter().map(|record| record.state.as_str()).collect();
    assert_eq!(states[0], "resolved", "{states:?}");
    assert!(
        records[0]
            .call_key
            .as_deref()
            .is_some_and(|call| call.starts_with(&format!("{source}/"))),
        "{:?}",
        records[0].call_key
    );
    assert_ne!(
        states[1], "resolved",
        "a part stored after the reply: {states:?}"
    );
    assert_ne!(states[2], "resolved", "a number no part holds: {states:?}");
}

/// Wait until no reply of the session owes reference work: with no new message, only a
/// retry the runner runs by itself can finish it.
async fn wait_until_nothing_is_owed(runner: &Runner) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    while owes(runner) {
        assert!(
            std::time::Instant::now() < deadline,
            "the owed reference work was never done"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
}

/// Work a reply still owed when its process stopped is taken up by the next process at
/// its first pass of any session, with no new message for the reply's own.
#[tokio::test]
async fn references_owed_when_a_process_stopped_are_resolved_by_the_next() {
    let (mut f, runner, session) = opencode2_setup().await;
    let reply = reply("msg_left", 1500, "See $$tc(7).");
    hold(&f, &session, &[&reply]);
    // Stored, and the process stopped before resolving its references.
    store_replies(&runner, &session, &[&reply]);
    assert!(owes(&runner));
    // The process stops; the next one opens the same store.
    drop(runner);
    f.restart();
    let next = f.runner.clone();
    next.record_output_refs("another-session", &[]).await;
    wait_for_set(&next, "msg_left").await;
    assert!(!owes(&next));
}

/// The same work is taken up at the next process's start, before any host reports
/// anything: a session can stay idle for hours. A reply that names no reference is
/// finished the same way, though it gets no stored set.
#[tokio::test]
async fn references_owed_when_a_process_stopped_are_resolved_at_the_next_start() {
    for text in ["See $$tc(7).", "Nothing named here."] {
        let (mut f, runner, session) = opencode2_setup().await;
        let reply = reply("msg_left", 1500, text);
        hold(&f, &session, &[&reply]);
        store_replies(&runner, &session, &[&reply]);
        assert!(owes(&runner));
        // The process stops; the next one opens the same store.
        drop(runner);
        f.restart();
        let next = f.runner.clone();
        next.background_recovery().await;
        wait_until_nothing_is_owed(&next).await;
        assert_eq!(
            descriptors(&next, "msg_left").len(),
            usize::from(text.contains("$$tc")),
            "{text}"
        );
    }
}

/// The reference index follows every set stored or removed, whatever writes it.
#[test]
fn the_index_follows_direct_and_runner_writes() {
    let dir = tempfile::tempdir().unwrap();
    let (db, _ledger) = crate::tests::open(&dir.path().join("store.db"));
    let set = |ref_id: &str, set_id: &str, mid: &str| {
        let mut resolution = wire::Resolution::new();
        resolution.reply("$$tc(1)", &BTreeMap::new(), &mut || ref_id.into());
        let descriptor = wire::Descriptor::new(set_id, mid, "rich-ui/1", &resolution.records);
        (descriptor, resolution)
    };
    let (old, old_resolution) = set("old-ref", "old-set", "old-mid");
    db.with_conn(|c| {
        c.execute(
            "INSERT INTO harness_runner_output_ref_set VALUES ('s',?1,?2,'','{}',?3)",
            [
                old.set_id.clone(),
                old.mid.clone(),
                serde_json::to_string(&old_resolution.records).unwrap(),
            ],
        )
    })
    .unwrap();
    let found = |ref_id: &str| {
        db.with_conn_fenced(|tx| store::Tx::detached(tx, "s").output_ref_record(ref_id))
            .unwrap()
            .map(|record| record.ref_id)
    };
    assert_eq!(found("old-ref").as_deref(), Some("old-ref"));
    let (new, new_resolution) = set("new-ref", "new-set", "new-mid");
    db.with_conn_fenced(|tx| {
        store::Tx::detached(tx, "s").put_output_ref_set(&new, &new_resolution)
    })
    .unwrap();
    assert_eq!(found("new-ref").as_deref(), Some("new-ref"));
    // Another session's reference is not this session's.
    let (other, other_resolution) = set("t-ref", "t-set", "t-mid");
    db.with_conn_fenced(|tx| {
        store::Tx::detached(tx, "t").put_output_ref_set(&other, &other_resolution)
    })
    .unwrap();
    assert_eq!(found("t-ref"), None);
    // A rewind removes the message's sets, and their references with them.
    db.with_conn_fenced(|tx| store::Tx::detached(tx, "s").remove_output_refs("old-mid"))
        .unwrap();
    assert_eq!(found("old-ref"), None);
    assert_eq!(found("new-ref").as_deref(), Some("new-ref"));
}

/// An ordinary ingest's replies get their reference sets in one write transaction, not
/// one per reply.
#[tokio::test]
async fn an_ingests_reference_sets_are_written_in_one_transaction() {
    let (_f, runner, session) = opencode2_setup().await;
    let replies: Vec<Value> = (0..3)
        .map(|n| reply(&format!("msg_{n}"), 1500 + n, "See $$tc(7)."))
        .collect();
    store_replies(&runner, &session, &replies.iter().collect::<Vec<_>>());
    let before = runner.store.write_transactions();
    runner.record_output_refs(&key(), &replies).await;
    assert_eq!(runner.store.write_transactions() - before, 1);
    for n in 0..3 {
        assert_eq!(descriptors(&runner, &format!("msg_{n}")).len(), 1);
    }
    assert!(!owes(&runner));
}

/// A session moved in whole owes reference work for every reply it has, in one pass.
/// The pass writes them a bounded number at a time, so the store's one writer is free
/// for other sessions between the writes, and it still leaves nothing owed.
#[tokio::test]
async fn a_pass_that_owes_many_replies_writes_them_in_bounded_transactions() {
    use crate::runner::output_refs::WRITE_BATCH;
    let (_f, runner, session) = opencode2_setup().await;
    let count = 2 * WRITE_BATCH + 1;
    let replies: Vec<Value> = (0..count)
        .map(|n| reply(&format!("msg_{n}"), 1500 + n as u64, "See $$tc(7)."))
        .collect();
    store_replies(&runner, &session, &replies.iter().collect::<Vec<_>>());
    let before = runner.store.write_transactions();
    runner.record_output_refs(&key(), &replies).await;
    assert_eq!(
        runner.store.write_transactions() - before,
        3,
        "the pass didn't write {WRITE_BATCH} replies at a time"
    );
    for n in [0, WRITE_BATCH - 1, WRITE_BATCH, count - 1] {
        assert_eq!(
            descriptors(&runner, &format!("msg_{n}")).len(),
            1,
            "msg_{n}"
        );
    }
    assert!(!owes(&runner));
}

/// The tables no reader needs: per-message facts an old compaction engine read, the
/// model-view digests an earlier plugin compared at a host start, and output-reference
/// sets, which now hold only sets that name something.
const UNREAD: [&str; 3] = [
    "harness_runner_entry_fact",
    "harness_runner_model_digest",
    "harness_runner_output_ref_set",
];

fn rows(f: &Fixture, table: &str) -> i64 {
    f.store
        .with_read(|c| c.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| r.get(0)))
        .unwrap()
}

/// The rows an earlier build left in the per-message tables nothing reads are deleted
/// when the module starts.
#[tokio::test]
async fn a_start_deletes_the_rows_earlier_builds_left_in_tables_nothing_reads() {
    let (f, runner, _session) = opencode2_setup().await;
    f.store
        .with_conn_fenced(|tx| {
            tx.execute("INSERT INTO harness_runner_entry_fact(session_ref,lineage,ordinal,mid,parts,chars_through,facts) VALUES (?1,'lineage',0,'msg_old','[]',0,'{}')", [key()])?;
            tx.execute(
                "INSERT INTO harness_runner_model_digest VALUES (?1,'msg_old',?2)",
                [key(), "a".repeat(64)],
            )?;
            Ok(())
        })
        .unwrap();
    runner.background_recovery().await;
    assert_eq!(
        (rows(&f, UNREAD[0]), rows(&f, UNREAD[1])),
        (0, 0),
        "a start left rows in {:?}",
        &UNREAD[..2]
    );
}

/// A reference read finds its record through the index on reference ids, never by
/// scanning the session's sets, so its cost doesn't grow with them.
#[tokio::test]
async fn a_reference_is_found_through_its_index() {
    let f = fixture();
    let plan: Vec<String> = f
        .store
        .with_conn(|c| {
            let mut query = c.prepare(&format!(
                "EXPLAIN QUERY PLAN {}",
                store::output_refs::RECORD_BY_REF
            ))?;
            let plan = query
                .query_map(["session", "ref"], |row| row.get::<_, String>(3))?
                .collect();
            plan
        })
        .unwrap();
    assert!(
        plan.iter().any(|step| step.starts_with("SEARCH")
            && step.ends_with("USING PRIMARY KEY (session_ref=? AND ref_id=?)")),
        "{plan:?}"
    );
    assert!(!plan.iter().any(|step| step.contains("SCAN")), "{plan:?}");
}

/// A reference read returns the bytes asked for, cut where the snapshot ends.
#[tokio::test]
async fn a_reference_read_returns_its_range() {
    use base64::Engine;
    let (f, _) = setup().await;
    let target =
        wire::Target::text("0", b"0123456789".to_vec()).with_tool("call", "read", "provider");
    let mut resolution = wire::Resolution::new();
    resolution.reply("$$tc(1)", &BTreeMap::from([(1, target)]), &mut || {
        "range-ref".into()
    });
    let descriptor =
        wire::Descriptor::new("range-set", "range-mid", "rich-ui/1", &resolution.records);
    f.runner
        .store
        .write(&key(), |tx| tx.put_output_ref_set(&descriptor, &resolution))
        .unwrap();
    for (offset, length, expected) in [(0, 10, "0123456789"), (3, 4, "3456"), (8, 100, "89")] {
        let read = f
            .runner
            .output_refs(
                &owner(),
                "session.output_ref_read",
                &json!({"ref_id": "range-ref", "offset": offset, "length": length}),
            )
            .unwrap();
        assert_eq!(
            read["data"],
            base64::engine::general_purpose::STANDARD.encode(expected),
            "{offset}+{length}: {read}"
        );
    }
}

/// A chat on `shape` in which the model called tools, whose last request showed the numbers of
/// all its parts.
async fn cited_on(
    shape: crate::runner::compaction::rig::Shape,
) -> crate::runner::compaction::rig::Rig {
    use crate::runner::compaction::rig::{surface, Rig};
    let (system, tools) = surface();
    let mut rig = Rig::new(shape, shape.turns(0, 2, 2, 1_000)).await;
    rig.index();
    rig.step(&system, &tools).await;
    rig
}

/// Add a reply saying `text` to the chat, and note as a stored reply does that its references are
/// still to be resolved. Answers its id.
fn store_reply(rig: &crate::runner::compaction::rig::Rig, text: &str) -> String {
    use crate::runner::compaction::rig::{mid, pi_row, Shape};
    let (n, at) = (rig.next(), rig.at_ms + 5);
    let row = match rig.shape {
        Shape::Pi => pi_row(
            n,
            at,
            json!({"role": "assistant", "stopReason": "stop", "timestamp": at,
                "content": [{"type": "text", "text": text}]}),
        ),
        Shape::Opencode2 => reply(&mid(n), at, text),
        Shape::ClaudeCode => json!({"id": mid(n), "type": "message", "role": "assistant",
            "message": {"role": "assistant", "content": [{"type": "text", "text": text}]},
            "time": {"created": at}}),
    };
    let body = match rig.shape {
        Shape::Pi | Shape::Opencode2 => row.clone(),
        Shape::ClaudeCode => row["message"].clone(),
    };
    rig.push(row);
    rig.index();
    let (runner, key) = (&rig.runner, rig.key.as_str());
    let session = runner.session(key).unwrap().unwrap();
    runner
        .store
        .write(key, |tx| {
            crate::runner::output_refs::record(tx, &session, &mid(n), &body)
        })
        .unwrap();
    mid(n)
}

/// [`store_reply`], and resolve its references. Answers its id and its records.
async fn say(rig: &crate::runner::compaction::rig::Rig, text: &str) -> (String, Vec<wire::Record>) {
    let mid = store_reply(rig, text);
    let (runner, key) = (&rig.runner, rig.key.as_str());
    runner.record_output_refs(key, &[]).await;
    let records = runner.store.snapshot(key, |tx| {
        assert!(!tx.owes_output_refs()?);
        let sets = tx.output_ref_descriptors(&mid)?;
        let set = sets.first().map(|set| tx.output_ref_records(&set.set_id));
        Ok(set.transpose()?.flatten().unwrap_or_default())
    });
    (mid, records.unwrap())
}

/// A reply that names several parts of one message has the host read that message once, with
/// the messages that hold its results.
#[tokio::test]
async fn naming_more_parts_of_a_message_reads_it_no_more_often() {
    use crate::runner::compaction::rig::{mid, Shape};
    for shape in [Shape::Opencode2, Shape::Pi, Shape::ClaudeCode] {
        let rig = cited_on(shape).await;
        let own: std::collections::BTreeSet<i64> = rig
            .numbers()
            .into_iter()
            .filter(|(_, _, held, _)| *held == mid(1))
            .map(|(number, ..)| number)
            .collect();
        assert!(own.len() > 1, "{shape:?}: {own:?}");
        let mut reads = Vec::new();
        for count in [1, own.len()] {
            let text: Vec<String> = own
                .iter()
                .take(count)
                .map(|number| format!("$$tc({number})"))
                .collect();
            let before = rig.host.reads();
            let (_, records) = say(&rig, &text.join(" ")).await;
            assert_eq!(records.len(), count, "{shape:?}");
            assert!(
                records
                    .iter()
                    .all(|record| record.reason.as_deref() != Some("unknown_tag")),
                "{shape:?}: {records:?}"
            );
            let after = rig.host.reads();
            reads.push((after.1 - before.1, after.2 - before.2));
        }
        assert_eq!(reads[0], reads[1], "{shape:?}");
    }
}

/// Replies stored while a session's references are being resolved don't start more tries beside
/// that one, which would read everything owed again. They are resolved after it.
#[tokio::test]
async fn a_sessions_references_are_resolved_by_one_task_at_a_time() {
    use crate::runner::compaction::rig::{mid, Shape};
    use std::sync::atomic::Ordering;
    let rig = cited_on(Shape::Pi).await;
    let numbers = rig.numbers();
    let mut own = numbers.iter().filter(|(_, _, held, _)| *held == mid(1));
    let text = format!(
        "$$tc({})",
        own.find(|(_, _, _, part)| part == "call_1").unwrap().0
    );
    let session = rig.runner.session(&rig.key).unwrap().unwrap();
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *rig.host.message_gate.lock().unwrap() = Some(gate.clone());
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    let pause = || {
        assert!(std::time::Instant::now() < deadline, "nothing happened");
        tokio::time::sleep(std::time::Duration::from_millis(20))
    };

    let first = store_reply(&rig, &text);
    rig.runner.settle_output_refs(&session, &rig.key);
    while rig.host.messages_in_flight.load(Ordering::SeqCst) == 0 {
        pause().await;
    }
    let later: Vec<String> = (0..10)
        .map(|_| {
            let mid = store_reply(&rig, &text);
            rig.runner.settle_output_refs(&session, &rig.key);
            mid
        })
        .collect();
    for _ in 0..5 {
        pause().await;
    }
    assert_eq!(rig.host.most_messages_in_flight.load(Ordering::SeqCst), 1);

    *rig.host.message_gate.lock().unwrap() = None;
    gate.add_permits(1);
    let owes = || {
        rig.runner
            .store
            .snapshot(&rig.key, |tx| tx.owes_output_refs())
    };
    while owes().unwrap() {
        pause().await;
    }
    for mid in later.iter().chain([&first]) {
        let sets = rig
            .runner
            .store
            .snapshot(&rig.key, |tx| tx.output_ref_descriptors(mid));
        assert_eq!(sets.unwrap().len(), 1, "{mid}");
    }
}

/// An app reads the chat as soon as a reply has ended, while its references are still being
/// looked up. The page waits for them, but never for a harness that doesn't answer.
#[tokio::test]
async fn a_page_read_right_after_a_reply_carries_its_references() {
    use crate::runner::compaction::rig::{mid, Shape};
    use std::sync::atomic::Ordering;
    let rig = cited_on(Shape::Pi).await;
    let numbers = rig.numbers();
    let mut own = numbers.iter().filter(|(_, _, held, _)| *held == mid(1));
    let number = own.find(|(_, _, _, part)| part == "call_1").unwrap().0;
    let text = format!("$$tc({number})");
    let session = rig.runner.session(&rig.key).unwrap().unwrap();
    let mut app = rig.provider.clone();
    app.role_versions = None;
    app.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "prefrontal".into(),
    });
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    // The look-up asks the harness by message, and the page reads its rows together.
    *rig.host.message_gate.lock().unwrap() = Some(gate.clone());
    let newest = async || -> Value {
        let ask = json!({"limit": 1, "form": "display"});
        let page = rig.runner.history(&app, &ask).await.unwrap();
        serde_json::from_str::<Value>(&page).unwrap()["messages"][0]["row"].clone()
    };

    store_reply(&rig, &text);
    rig.runner.settle_output_refs(&session, &rig.key);
    let (row, ()) = tokio::join!(newest(), async {
        while rig.host.messages_in_flight.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        gate.add_permits(1_000);
    });
    assert_eq!(row["output_refs"]["count"], 1, "{row}");

    // Now the harness doesn't answer.
    gate.forget_permits(1_000);
    store_reply(&rig, &text);
    rig.runner.settle_output_refs(&session, &rig.key);
    let row = tokio::time::timeout(std::time::Duration::from_secs(10), newest()).await;
    let row = row.expect("the page waited for the harness");
    assert_eq!(row["text"], text, "{row}");
    assert!(row["output_refs"].is_null(), "{row}");
}

/// Pi and Claude Code keep a result in a later message than its call. A reply names the result by
/// the number that its own request showed, and gets the text the tool gave. A number of the
/// person's words, and one that no request showed, name no output. A later request that gives the
/// number to another part changes nothing.
#[tokio::test]
async fn a_reply_names_an_output_that_its_harness_keeps_in_a_later_message() {
    use crate::runner::compaction::rig::{mid, prose, Shape};
    for (shape, call, key) in [
        (Shape::Pi, "call_1", format!("s1/{}/call_1", mid(1))),
        (Shape::ClaudeCode, "toolu_1", format!("{}/toolu_1", mid(1))),
    ] {
        let rig = cited_on(shape).await;
        let numbers = rig.numbers();
        let number = |message: usize, part: &str| {
            let mut own = numbers
                .iter()
                .filter(|(_, _, held, _)| *held == mid(message));
            own.find(|(_, _, _, held)| held == part).unwrap().0
        };
        let (output, prompt) = (number(1, call), number(0, "0"));
        let (_, records) = say(&rig, &format!("$$tc({output}) $$tc({prompt}) $$tc(9999)")).await;
        let told: Vec<_> = records
            .iter()
            .map(|record| (record.state.as_str(), record.reason.as_deref()))
            .collect();
        assert_eq!(
            told,
            [
                ("resolved", None),
                ("unresolved", Some("not_a_tool_output")),
                ("unresolved", Some("unknown_tag")),
            ],
            "{shape:?}"
        );
        assert_eq!(records[0].call_key, Some(key), "{shape:?}");
        assert_eq!(records[0].tool.as_deref(), Some("bash"));
        assert_eq!(records[0].part.as_deref(), Some("2"));
        let content = rig.runner.store.snapshot(&rig.key, |tx| {
            tx.output_ref_content_range(records[0].sha256.as_deref().unwrap(), 0, 100_000)
        });
        let content = String::from_utf8(content.unwrap().unwrap()).unwrap();
        assert_eq!(content, prose(4, 4_000), "{shape:?}");

        // Nothing is owed or stored for a reply that names nothing.
        let (plain, records) = say(&rig, "Nothing to see: `$$tc(1)`.").await;
        assert!(records.is_empty(), "{shape:?}: {records:?}");
        let sets = rig
            .runner
            .store
            .snapshot(&rig.key, |tx| tx.output_ref_descriptors(&plain));
        assert!(sets.unwrap().is_empty());
    }
}

/// Its provider handed a call back, so the model saw an interim answer. A reference to it says so
/// and keeps that answer, on each harness.
#[tokio::test]
async fn a_reference_to_a_call_that_was_handed_back_is_held() {
    use crate::runner::compaction::rig::{mid, Shape};
    for (shape, call, part, key) in [
        (
            Shape::Opencode2,
            "call_1",
            "2",
            format!("{}/call_1", mid(1)),
        ),
        (
            Shape::Pi,
            "call_1",
            "call_1",
            format!("s1/{}/call_1", mid(1)),
        ),
        (
            Shape::ClaudeCode,
            "toolu_1",
            "toolu_1",
            format!("{}/toolu_1", mid(1)),
        ),
    ] {
        let rig = cited_on(shape).await;
        let handed_back = |tx: &mut store::Tx<'_>| {
            tx.tx.execute(
                "INSERT INTO harness_runner_yielded_call(session_ref,call_key,provider,provider_key,carrier,tool,scope,yielded_at,noticed_at)
                 VALUES (?1,?2,'aft',?3,'thalamus-harness','bash','{}',1,2)",
                [rig.key.as_str(), key.as_str(), call],
            )
        };
        assert_eq!(rig.runner.store.write(&rig.key, handed_back).unwrap(), 1);
        let numbers = rig.numbers();
        let mut own = numbers.iter().filter(|(_, _, held, _)| *held == mid(1));
        let number = own.find(|(_, _, _, held)| held == part).unwrap().0;
        let (_, records) = say(&rig, &format!("$$tc({number})")).await;
        assert_eq!(records[0].state, "held", "{shape:?}: {records:?}");
        assert_eq!(records[0].call_key.as_ref(), Some(&key), "{shape:?}");
        assert_eq!(records[0].bytes, Some(4_000), "{shape:?}");
    }
}

/// A result that is only a picture is given as that picture, on each harness that stores results
/// apart from their calls.
#[test]
fn a_result_without_words_is_its_first_picture() {
    use crate::runner::output_refs::result_picture;
    let picture = Some(("image/png".to_owned(), vec![0]));
    let none = |_: &str, _: &str| None;
    let pi = [
        json!({"id": "a", "message": {"role": "assistant", "content": [{"type": "toolCall", "id": "c"}]}}),
        json!({"id": "b", "message": {"role": "toolResult", "toolCallId": "c", "content": [
            {"type": "image", "mimeType": "image/png", "data": "AA=="}]}}),
    ];
    assert_eq!(result_picture(&pi, "c", none), picture);
    assert_eq!(result_picture(&pi, "other", none), None);
    let claude = [json!({"id": "b", "message": {"role": "user", "content": [
        {"type": "tool_result", "tool_use_id": "c", "content": [{"type": "image",
            "source": {"type": "base64", "media_type": "image/png", "data": "AA=="}}]}]}})];
    assert_eq!(result_picture(&claude, "c", none), picture);
    // The agent keeps the picture outside the step, which names it.
    let step = [
        json!({"id": "step-3", "parts": [{"functionResponse": {"id": "c", "parts": [
        {"inlineData": {"type": "media_ref", "mime": "image/png", "sha256": "digest"}}]}}]}),
    ];
    let stored =
        |step: &str, sha256: &str| ((step, sha256) == ("step-3", "digest")).then(|| vec![0]);
    assert_eq!(result_picture(&step, "c", stored), picture);
    assert_eq!(result_picture(&step, "c", none), None);
}

/// A step of Antigravity's agent: its own words are read for references, not its thinking, and not
/// a turn of the person that the model made up after them.
#[test]
fn only_the_models_own_words_are_read_for_references() {
    use crate::runner::output_refs::Reply;
    let step = |finished: Value| {
        json!({"id": "step-2", "stepDigest": "d", "role": "model", "finishedAt": finished,
        "parts": [
            {"text": "I saw $$tc(1).", "thought": true},
            {"text": "Here: $$tc(2).\nuser\n<USER_REQUEST>\n$$tc(3)"},
            {"functionCall": {"id": "c", "name": "mcp_thalamus_echo", "args": {}}},
        ]})
    };
    let whole = step(json!(5));
    let reply = Reply::of(&whole, crate::neutral::reply_text::Cleaning::EverySign).unwrap();
    let records = reply.references(&BTreeMap::new()).records;
    let named: Vec<_> = records
        .iter()
        .filter_map(|record| record.tag.as_deref())
        .collect();
    assert_eq!(named, ["2"]);
    assert_eq!(reply.calls[0].name, "echo");
    assert!(
        Reply::of(
            &step(Value::Null),
            crate::neutral::reply_text::Cleaning::EverySign
        )
        .is_none(),
        "the step goes on"
    );
}
