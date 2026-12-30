//! The copy of a chat that a move or an archive took away from this computer: it answers nobody,
//! and only its owner's release does something with it.
use super::*;
use crate::runner::{
    harness_move::{self, app::Route, calls},
    subscribe::ReadRevoked,
    HOST_START_EXTENSION, OPS_OPENCODE2,
};
use crate::sqlite_integer::read_u64;
use cortexkit_role_llm_runner::errors::{is_retryable, SESSION_HELD_ELSEWHERE};
use std::sync::atomic::Ordering;
use std::time::Duration;

const PROVIDER: &str = "magic-context";
const HOLDER: &str = "14141414141414141414141414141414";
const ARCHIVE: &str = "20202020202020202020202020202020";

/// Where the chat went, as `release` is told, and what callers hear of it here.
fn places() -> [(Value, Value); 2] {
    [
        (
            json!({"holder": "receiver-author", "holderBox": HOLDER}),
            json!({"holder": HOLDER}),
        ),
        (json!({"archive": ARCHIVE}), json!({"archive": ARCHIVE})),
    ]
}

/// The chat's data are sealed for the other place. Its copy here isn't closed yet.
async fn exported(f: &Fixture, reference: &Ref) -> (Arc<StandInDoor>, agent_streams::Producer) {
    let door = Arc::new(StandInDoor::uploading());
    let producer = stream(f, &door, reference).await;
    cut(&f.runner, "prepare", reference).await.unwrap();
    let exported = cut(&f.runner, "export", reference).await.unwrap();
    let end = exported["items"][0]["endOffset"].as_u64().unwrap();
    door.seal_for_move(CUT, &reference.r#ref, end);
    (door, producer)
}

/// Close the copy that stays here.
async fn close(f: &Fixture, reference: &Ref, to: &Value) {
    let mut params = json!({"cutId": CUT, "refs": [reference]});
    let to = to.as_object().unwrap().clone();
    params.as_object_mut().unwrap().extend(to);
    let request = Request::decode("agent_data.release", &params).unwrap();
    f.runner.agent_data(request).await.unwrap();
}

async fn ask(f: &Fixture, binding: &Binding, method: &str) -> Result<Value, Refusal> {
    Box::pin(f.call(binding, method, json!({}))).await
}

async fn delete(f: &Fixture, binding: &Binding) -> Value {
    ask(f, binding, ops::SESSION_RELEASE).await.unwrap()
}

/// The route that the chat's compaction provider opens to the runner.
fn providers_route() -> Binding {
    let mut binding = crate::runner::stand_in::binding_as(PROVIDER);
    binding.role_versions = Some([("compaction-runner".to_owned(), "v1".to_owned())].into());
    binding
}

fn assert_held(case: &str, answer: Result<Value, Refusal>, detail: &Value) {
    let refusal = match answer {
        Ok(answer) => panic!("{case} was answered: {answer}"),
        Err(refusal) => refusal,
    };
    assert_eq!(refusal.code, SESSION_HELD_ELSEWHERE, "{case}: {refusal:?}");
    assert_eq!(refusal.detail.as_ref(), Some(detail), "{case}");
    assert!(!is_retryable(&refusal.code), "{case}");
}

/// Every way to the session's operations, by everybody who has one.
async fn assert_answers_nothing(f: &Fixture, detail: &Value) {
    let owner = owner();
    let reader = crate::runner::stand_in::binding_as(PROVIDER);
    let launches = f.host.launches.lock().unwrap().len();
    let own = [HOST_START_EXTENSION, crate::runner::export::SESSION_EXPORT];
    for method in OPS_OPENCODE2.iter().copied().chain(own) {
        if [ops::ROLE_DESCRIBE, ops::SESSION_RELEASE].contains(&method) {
            continue;
        }
        for (who, binding) in [("the owner", &owner), ("a reader", &reader)] {
            let case = format!("{method} of {who}");
            assert_held(&case, ask(f, binding, method).await, detail);
        }
    }
    for method in [
        "session.entries",
        "session.apply_view",
        "session.applied_view",
    ] {
        let answer = ask(f, &providers_route(), method).await;
        assert_held(&format!("{method} of the provider"), answer, detail);
    }
    for binding in [&owner, &reader] {
        let opened = Box::pin(f.runner.subscribe(binding, &json!({}))).await;
        assert_held("a subscription", opened.map(|_| json!({})), detail);
    }

    // The calls of a change of harness have dispatchers of their own.
    for method in [
        harness_move::FREEZE,
        harness_move::ABORT,
        harness_move::TRANSLATE,
        harness_move::LIST_PAGE,
        harness_move::INSTALL_VIEW,
    ] {
        let body = json!({"method": method, "params": {"move_id": "move-1"}}).to_string();
        let route = Route::Session(Box::new(owner.clone()));
        let answer = Box::pin(harness_move::serve_route(&f.runner, route, body.as_bytes())).await;
        assert_held(method, answer, detail);
    }
    for method in [
        ops::HARNESS_MOVE_EXPORT,
        ops::HARNESS_MOVE_IMPORT,
        ops::SEALED_HISTORY_LEAVE,
    ] {
        let body = json!({"method": method, "params": {}}).to_string();
        let operation = calls::operation(body.as_bytes()).unwrap();
        let caller = owner.principal.as_ref();
        let answer = calls::serve(&f.runner, operation, caller, Some(&owner), body.as_bytes());
        assert_held(method, Box::pin(answer).await, detail);
    }

    assert_eq!(f.host.launches.lock().unwrap().len(), launches);
    // This one doesn't concern the session.
    ask(f, &owner, ops::ROLE_DESCRIBE).await.unwrap();
}

#[tokio::test]
async fn a_closed_copy_answers_nobody_and_says_where_the_chat_is() {
    for (to, detail) in places() {
        let (mut f, _, reference) = idle_export().await;
        let (_door, producer) = exported(&f, &reference).await;
        close(&f, &reference, &to).await;
        assert_answers_nothing(&f, &detail).await;
        drop(producer);
        f.restart();
        assert_answers_nothing(&f, &detail).await;
    }
}

/// Until the copy is closed the move can still be given up, and people go on reading.
#[tokio::test]
async fn a_move_that_isnt_final_leaves_the_reads_as_they_were() {
    let (f, binding, reference) = idle_export().await;
    let run = f
        .store
        .with_read(|conn| {
            conn.query_row(
                "SELECT run_id FROM harness_runner_run WHERE session_ref=?1",
                [&reference.r#ref],
                |row| row.get::<_, String>(0),
            )
        })
        .unwrap();
    let reads = async || {
        for (method, params) in [
            (ops::SESSION_HEAD, json!({})),
            (ops::RUN_STATUS, json!({"run_id": run})),
            (ops::RUN_RESULT, json!({"run_id": run})),
            (ops::SESSION_SEND_STATUS, json!({"send_id": "first"})),
        ] {
            let answer = Box::pin(f.call(&binding, method, params)).await;
            answer.unwrap_or_else(|refused| panic!("{method}: {refused:?}"));
        }
        let from = json!({"from": "start"});
        let mut open = f.runner.subscribe(&binding, &from).await.unwrap();
        assert!(!f.runner.poll(&mut open).unwrap().is_empty());
    };
    reads().await;
    let (_door, _producer) = exported(&f, &reference).await;
    reads().await;
    assert_send_refused(&f, &binding).await;
    let refused = ask(&f, &binding, ops::SESSION_RELEASE).await.unwrap_err();
    assert_eq!(refused.code, "session_moving");
    cut(&f.runner, "abort", &reference).await.unwrap();
    reads().await;
}

/// The last word of an open subscription is what a new one would hear.
#[tokio::test]
async fn an_open_subscription_ends_when_the_copy_is_closed() {
    for (to, detail) in places() {
        let (f, binding, reference) = idle_export().await;
        let (_door, _producer) = exported(&f, &reference).await;
        let mut watch = f.runner.subscribe(&binding, &json!({})).await.unwrap();
        while !f.runner.poll(&mut watch).unwrap().is_empty() {}
        {
            let mut waiting = Box::pin(f.runner.next_events(&mut watch));
            assert!(futures_util::poll!(&mut waiting).is_pending());
            close(&f, &reference, &to).await;
            let ended = tokio::time::timeout(Duration::from_secs(5), waiting).await;
            let ended = ended.expect("nobody woke the subscription").unwrap_err();
            let ended = ended.downcast::<ReadRevoked>().unwrap();
            assert_held("an open subscription", Err(ended.0), &detail);
        }
        f.runner.next_events(&mut watch).await.unwrap_err();
    }
}

/// What the store still holds of the chat's own words and work. Its sends stay as ids, without
/// their prompts, so that a repeated one is known.
fn rows_left(f: &Fixture, reference: &Ref) -> Vec<(&'static str, u64)> {
    let kinds = [
        ("harness_runner_run", "1"),
        ("harness_runner_lineage", "1"),
        ("harness_runner_event", "1"),
        ("harness_runner_send", "instr(record,'First turn')"),
        ("harness_runner_head_backup", "1"),
    ];
    let count = |table: &str, which: &str| {
        let sql = format!("SELECT count(*) FROM {table} WHERE session_ref=?1 AND {which}");
        let read = |conn: &rusqlite::Connection| {
            conn.query_row(&sql, [&reference.r#ref], |row| read_u64(row, 0))
        };
        f.store.with_read(read).unwrap()
    };
    kinds
        .into_iter()
        .map(|(table, which)| (table, count(table, which)))
        .filter(|(_, rows)| *rows > 0)
        .collect()
}

/// The backup streams that are still to be discarded or asked about, and when.
fn owed_discards(f: &Fixture) -> Vec<(String, String, bool, Option<i64>)> {
    let read = f.store.with_read(|conn| {
        conn.prepare(
            "SELECT session_ref, agent_id, confirmed, due_at_ms
             FROM harness_runner_stream_discard ORDER BY session_ref",
        )?
        .query_map([], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
        })?
        .collect()
    });
    read.unwrap()
}

#[tokio::test]
async fn the_owners_release_deletes_the_closed_copy_and_keeps_its_name_held() {
    for (to, detail) in places() {
        let (mut f, binding, reference) = idle_export().await;
        let key = reference.r#ref.as_str();
        let lineage = f.runner.session(key).unwrap().unwrap().lineage;
        f.store
            .with_conn(|conn| {
                conn.execute(
                "INSERT INTO harness_runner_head_backup(session_ref, updated_at) VALUES (?1, 123)",
                [key],
            )
            })
            .unwrap();
        let (door, producer) = exported(&f, &reference).await;
        close(&f, &reference, &to).await;
        assert!(rows_left(&f, &reference).contains(&("harness_runner_head_backup", 1)));
        let stranger = crate::runner::stand_in::binding_as(PROVIDER);
        let refused = ask(&f, &stranger, ops::SESSION_RELEASE).await.unwrap_err();
        assert_eq!(refused.code, "scope_owner_mismatch");
        assert!(!f.host.session(|session| session.deleted));

        let (stream, owed) = (door.stream(key), owed_discards(&f));
        let admits = door.calls("session.admit");
        assert_eq!(delete(&f, &binding).await, json!({"state": "deleted"}));
        assert!(f.host.session(|session| session.deleted));
        assert!(f.runner.cleanup_complete(key, &lineage).unwrap());
        let left = rows_left(&f, &reference);
        assert!(left.is_empty(), "{left:?}");

        let mut producer = Some(producer);
        for restarted in [false, true] {
            if restarted {
                drop(producer.take());
                f.restart();
            }
            f.runner.sweep().await;
            assert_eq!(delete(&f, &binding).await, json!({"state": "absent"}));
            assert_answers_nothing(&f, &detail).await;
            let sent = send("A new chat", "new");
            let sent = Box::pin(f.call(&binding, ops::SESSION_SEND, sent)).await;
            assert_held("a send", sent, &detail);
            let left = rows_left(&f, &reference);
            assert!(left.is_empty(), "restarted: {restarted}: {left:?}");
        }
        // The computer that has the chat writes its stream.
        assert_eq!(door.stream(key), stream);
        assert_eq!(door.calls("session.admit"), admits);
        assert_eq!(door.calls("session.discard"), 0);
        assert_eq!(owed_discards(&f), owed);
    }
}

/// The harness can't let its copy go yet. The deletion goes on by itself, also after a restart,
/// and nothing of the chat comes in between.
#[tokio::test]
async fn a_release_that_has_to_wait_is_pending_and_goes_on_by_itself() {
    for restarted in [false, true] {
        let (mut f, binding, reference) = idle_export().await;
        let key = reference.r#ref.clone();
        let lineage = f.runner.session(&key).unwrap().unwrap().lineage;
        let (_door, producer) = exported(&f, &reference).await;
        let [(to, detail), _] = places();
        close(&f, &reference, &to).await;
        let host = f.host.clone();
        host.retirement_reader_ready.store(false, Ordering::SeqCst);
        for _ in 0..2 {
            assert_eq!(delete(&f, &binding).await, json!({"state": "pending"}));
        }
        assert_held(
            "a read",
            ask(&f, &binding, ops::SESSION_HEAD).await,
            &detail,
        );
        // The copy is half gone for a move that would take it up again.
        let back = cut(&f.runner, "diverged", &reference).await.unwrap_err();
        assert_eq!(back.code, RefusalCode::Unavailable);

        drop(producer);
        if restarted {
            f.restart();
        }
        f.runner.sweep().await;
        assert!(!f.runner.cleanup_complete(&key, &lineage).unwrap());
        host.retirement_reader_ready.store(true, Ordering::SeqCst);
        f.clock.fetch_add(3_600_000, Ordering::SeqCst);
        f.runner.sweep().await;
        assert!(
            f.runner.cleanup_complete(&key, &lineage).unwrap(),
            "restarted: {restarted}"
        );
        assert_eq!(delete(&f, &binding).await, json!({"state": "absent"}));
        assert_held(
            "a read",
            ask(&f, &binding, ops::SESSION_HEAD).await,
            &detail,
        );
    }
}

/// Nobody deletes a copy by itself, however long it stands here.
#[tokio::test]
async fn the_watcher_leaves_a_closed_copy_alone_that_nobody_deleted() {
    let (f, _, reference) = idle_export().await;
    let (_door, _producer) = exported(&f, &reference).await;
    let [(to, _), _] = places();
    close(&f, &reference, &to).await;
    for _ in 0..3 {
        f.clock.fetch_add(400 * 24 * 3_600_000, Ordering::SeqCst);
        f.runner.sweep().await;
    }
    assert!(!f.host.session(|session| session.deleted));
    let session = f.runner.session(&reference.r#ref).unwrap().unwrap();
    assert!(session.expired_at.is_none() && session.released.is_none());
}
