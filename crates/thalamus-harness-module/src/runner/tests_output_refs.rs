//! Durable references use the writing step's numbers, not a reader's current view.
use super::*;
use crate::runner::stand_in::{fixture, owner, Fixture};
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

pub(super) fn key() -> String {
    owner().session_ref().unwrap()
}

/// The fixture's OpenCode 2 session, and its runner.
pub(super) async fn opencode2_setup() -> (Fixture, Arc<Runner>, SessionRecord) {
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
pub(super) fn hold(f: &Fixture, session: &SessionRecord, rows: &[&Value]) {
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
                super::super::output_refs::record(tx, session, reply)?;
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
        .record_opencode2_output_refs(&key, std::slice::from_ref(&reply))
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
            super::super::output_refs::record(tx, &session, &reply)
        })
        .unwrap();
    runner
        .record_opencode2_output_refs(&key, std::slice::from_ref(&reply))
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
    next.record_opencode2_output_refs("another-session", &[])
        .await;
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

/// Sets stored before the index existed are in it once it is added, and it follows every
/// set stored or removed after, whatever writes it.
#[test]
fn the_index_holds_sets_from_before_it_and_after() {
    let dir = tempfile::tempdir().unwrap();
    let (db, _ledger) = crate::tests::open(&dir.path().join("store.db"));
    let set = |ref_id: &str, set_id: &str, mid: &str| {
        let mut resolution = wire::Resolution::new();
        resolution.reply("$$tc(1)", &BTreeMap::new(), &mut || ref_id.into());
        let descriptor = wire::Descriptor::new(set_id, mid, "rich-ui/1", &resolution.records);
        (descriptor, resolution)
    };
    // A set as a build without the index stores it.
    db.migrate(
        store::output_refs::NAMESPACE,
        store::output_refs::MIGRATIONS,
    )
    .unwrap();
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
    store::output_refs::enable(&db).unwrap();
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

/// Hand `rows` to the runner as the OpenCode 2 driver does after it reads the server:
/// they are stored, and the replies' reference work is done.
pub(super) async fn ingest(runner: &Arc<Runner>, session: &SessionRecord, rows: Vec<Value>) {
    let read_at = runner.dispatch_mark();
    crate::opencode2::driver::ingest(
        runner,
        &key(),
        &session.lineage,
        rows,
        read_at,
        None,
        |_, _| Ok(()),
    )
    .await
    .unwrap();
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
    runner.record_opencode2_output_refs(&key(), &replies).await;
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
    use super::super::output_refs::WRITE_BATCH;
    let (_f, runner, session) = opencode2_setup().await;
    let count = 2 * WRITE_BATCH + 1;
    let replies: Vec<Value> = (0..count)
        .map(|n| reply(&format!("msg_{n}"), 1500 + n as u64, "See $$tc(7)."))
        .collect();
    store_replies(&runner, &session, &replies.iter().collect::<Vec<_>>());
    let before = runner.store.write_transactions();
    runner.record_opencode2_output_refs(&key(), &replies).await;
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
