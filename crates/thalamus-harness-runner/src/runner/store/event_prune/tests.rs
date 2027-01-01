use super::*;
use crate::runner::{
    stand_in::{fixture, owner, Fixture},
    tests::send,
    SessionRecord,
};
use serde_json::json;

const SESSION: &str = "session";
const LINE: &str = "current";

fn legacy_rows(db: &SqliteStore, session: &str, first: i64, last: i64, sub: i64) {
    db.with_conn_fenced(|tx| {
        tx.execute(
            "WITH RECURSIVE seq(wal) AS (VALUES(?2) UNION ALL SELECT wal+1 FROM seq WHERE wal<?3)
             INSERT INTO harness_runner_event
             SELECT ?1,wal,?4,json_object('event','fixture','detail',?5) FROM seq",
            params![session, first, last, sub, "event payload ".repeat(16)],
        )
    })
    .unwrap();
}

fn tool_row(db: &SqliteStore, session: &str, wal: i64, sub: i64) {
    db.with_conn_fenced(|tx| {
        tx.execute(
            "INSERT INTO harness_runner_tool_change VALUES (?1,?2,?3,?4,?5)",
            params![
                session,
                format!("call-{wal}-{sub}"),
                wal,
                sub,
                json!({"event":{"type":"tool_changed"}}).to_string()
            ],
        )
    })
    .unwrap();
}

fn seed_backlog(f: &Fixture, session: &str, old: i64) {
    legacy_rows(&f.store, session, 1, old + KEPT, 0);
    // Seed rows left by an earlier runner, with no in-memory prune work queued.
    f.store.with_conn_fenced(|tx| {
        tx.execute("INSERT INTO harness_runner_session(session_ref,record,updated_at)
                    VALUES (?1,json_object('lineage',?2),0)", params![session, LINE])?;
        tx.execute("UPDATE harness_runner_event SET event=json_object('event','lineage_changed','lineage_id',?3)
                    WHERE session_ref=?1 AND wal_seq=?2", params![session, old + 1, LINE])?;
        Ok(())
    }).unwrap();
}

fn positions(db: &SqliteStore, session: &str) -> Vec<Position> {
    db.with_read(|conn| {
        conn.prepare(
            "SELECT wal_seq,sub_index FROM harness_runner_subscribe_event
                      WHERE session_ref=?1 ORDER BY wal_seq,sub_index",
        )?
        .query_map([session], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect()
    })
    .unwrap()
}

#[tokio::test]
async fn startup_event_prune_reclaims_backlog_after_move_thaws() {
    let f = fixture();
    seed_backlog(&f, SESSION, 10);
    let store = &f.runner.store;
    let frozen = f
        .store
        .with_conn_fenced(|_| {
            store
                .cuts
                .gate
                .reserve("cut", &[SESSION])
                .map_err(|_| rusqlite::Error::InvalidQuery)
        })
        .unwrap();
    f.runner.start_event_prune().await;
    assert_eq!(positions(&f.store, SESSION).first(), Some(&(1, 0)));
    assert!(store
        .event_prune
        .pending
        .lock()
        .unwrap()
        .contains_key(SESSION));
    drop(frozen);
    f.runner.prune_queued_events().await;
    assert_eq!(positions(&f.store, SESSION).first(), Some(&(11, 0)));
    assert!(store.event_prune.pending.lock().unwrap().is_empty());
}

#[test]
fn event_prune_leaves_retired_erasing_and_unanchored_sessions_alone() {
    let f = fixture();
    for session in ["retired", "erasing", "unanchored"] {
        seed_backlog(&f, session, 10);
    }
    f.store.with_conn_fenced(|tx| {
        tx.execute("INSERT INTO runner_retention VALUES ('retired',1,1)", [])?;
        tx.execute("INSERT INTO harness_runner_retirement_erase(session_ref) VALUES ('erasing')", [])?;
        tx.execute("UPDATE harness_runner_session SET record=json_object('lineage','no-anchor') WHERE session_ref='unanchored'", [])?;
        Ok(())
    }).unwrap();
    for session in ["retired", "erasing", "unanchored"] {
        assert_eq!(
            f.runner.store.prune_event_batch(session).unwrap().0,
            Batch::Finished(0)
        );
        assert_eq!(positions(&f.store, session).first(), Some(&(1, 0)));
    }
}

#[test]
fn event_prune_bounds_each_transaction_on_a_200k_prefix() {
    let f = fixture();
    // Mix tables so a batch may use its remaining budget on tool changes.
    let old = 199_997;
    seed_backlog(&f, SESSION, old);
    for sub in 1..=3 {
        tool_row(&f.store, SESSION, old, sub);
    }
    f.store
        .with_conn(|conn| conn.execute_batch("PRAGMA shrink_memory"))
        .unwrap();
    let (mut total, mut batches, mut longest) = (0, 0, Duration::ZERO);
    loop {
        let (batch, hold) = f.runner.store.prune_event_batch(SESSION).unwrap();
        longest = longest.max(hold);
        let (Batch::More(rows) | Batch::Finished(rows)) = batch else {
            panic!("{batch:?}")
        };
        assert!((1..=512).contains(&rows), "batch deleted {rows} rows");
        total += rows;
        batches += 1;
        if matches!(batch, Batch::Finished(_)) {
            break;
        }
    }
    eprintln!("EVENT_PRUNE rows={total} batches={batches} longest_hold={longest:?}");
    assert_eq!((total, batches), (200_000, 391));
    let kept = positions(&f.store, SESSION);
    assert_eq!(kept.len(), KEPT as usize);
    assert_eq!(kept.first(), Some(&(old + 1, 0)));
    assert_eq!(kept.last(), Some(&(old + KEPT, 0)));
}

async fn poll_first(f: &Fixture, from: Value) -> Vec<Value> {
    let mut subscription = f
        .runner
        .subscribe(&owner(), &json!({"from": from}))
        .await
        .unwrap();
    f.runner.poll(&mut subscription).unwrap()
}

#[tokio::test]
async fn line_switch_queues_event_prune_without_changing_subscriptions_or_wal_positions() {
    let f = fixture();
    let binding = owner();
    let key = binding.session_ref().unwrap();
    f.call(&binding, "session.send", send("prompt", "first"))
        .await
        .unwrap();
    f.handover_finished(&key).await;
    f.host.answer(&f.host.only(), "reply");
    f.observe(&key).await;
    let store = &f.runner.store;
    let old = store.last_cursor(&key).unwrap().unwrap();
    tool_row(&f.store, &key, old.wal_seq as i64, old.sub_index as i64 + 1);
    // Clear the initial session's queue entry so only the line switch can enqueue work.
    store.event_prune.pending.lock().unwrap().clear();
    let mut session: SessionRecord = f.runner.session(&key).unwrap().unwrap();
    session.lineage = "new-line".into();
    store
        .write(&key, |tx| {
            tx.put_session(&session, f.runner.now())?;
            tx.event(json!({"event": "old_line_tail"}));
            tx.event(json!({"event": "lineage_changed", "lineage_id": session.lineage}));
            tx.event(json!({"event": "new_line_event"}));
            Ok(())
        })
        .unwrap();
    let anchor = store
        .lineage_cursor(&key, &session.lineage)
        .unwrap()
        .unwrap();
    assert_eq!(anchor.sub_index, 1);
    let wal = anchor.wal_seq as i64;
    legacy_rows(&f.store, &key, wal + 1, wal + KEPT - 2, 0);
    tool_row(&f.store, &key, wal, 3);

    let from = json!(anchor.to_head());
    let expired = json!({"from": old.to_head()});
    let start = poll_first(&f, json!("start")).await;
    assert_eq!(start[0]["runner_event"], "lineage_changed");
    let resume = poll_first(&f, from.clone()).await;
    assert_eq!(resume[0]["runner_event"], "new_line_event");
    assert_eq!(
        f.runner
            .subscribe(&binding, &expired)
            .await
            .unwrap_err()
            .code,
        "cursor_expired"
    );
    let mut live_before = f
        .runner
        .subscribe(&binding, &json!({"from":"live"}))
        .await
        .unwrap();
    assert!(f.runner.poll(&mut live_before).unwrap().is_empty());

    f.runner.prune_queued_events().await;
    let kept = positions(&f.store, &key);
    assert_eq!(
        kept.first(),
        Some(&(wal, 1)),
        "pre-anchor rows survived the line-switch prune"
    );
    assert_eq!(kept.len(), KEPT as usize + 1);
    assert!(kept.contains(&(wal, 3)), "lost a post-anchor tool change");
    assert_eq!(poll_first(&f, json!("start")).await, start);
    assert_eq!(poll_first(&f, from).await, resume);
    assert_eq!(
        f.runner
            .subscribe(&binding, &expired)
            .await
            .unwrap_err()
            .code,
        "cursor_expired"
    );
    let mut live_after = f
        .runner
        .subscribe(&binding, &json!({"from":"live"}))
        .await
        .unwrap();
    let head = store.last_cursor(&key).unwrap().unwrap();
    store
        .write(&key, |tx| {
            tx.event(json!({"event": "after_prune"}));
            Ok(())
        })
        .unwrap();
    assert_eq!(
        store.last_cursor(&key).unwrap().unwrap().wal_seq,
        head.wal_seq + 1
    );
    let emitted = f.runner.poll(&mut live_after).unwrap();
    assert_eq!(emitted[0]["runner_event"], "after_prune");
    assert_eq!(f.runner.poll(&mut live_before).unwrap(), emitted);
}

#[tokio::test]
async fn same_line_event_prune_defers_during_a_step_and_keeps_its_live_replay_tail() {
    let f = fixture();
    let key = owner().session_ref().unwrap();
    f.call(&owner(), "session.send", send("prompt", "first"))
        .await
        .unwrap();
    f.handover_finished(&key).await;
    f.observe(&key).await;
    let store = &f.runner.store;
    let old_head = store.last_cursor(&key).unwrap().unwrap().wal_seq as i64;
    legacy_rows(&f.store, &key, old_head + 1, old_head + KEPT + 10, 0);
    let pending = json!({"started":true});
    let session = f.runner.session(&key).unwrap().unwrap();
    store
        .write(&key, |tx| {
            let (_, mut transport) = tx.transport()?;
            transport["canonical_controls"]["pending-mid"] = pending.clone();
            tx.put_transport(&transport)?;
            tx.event(json!({"event":{"type":"message_started","mid":"pending-mid"}}));
            Ok(())
        })
        .unwrap();
    // This tool change is older than the next anchor, but can replay with the step.
    tool_row(&f.store, &key, old_head + KEPT + 11, 1);
    store.event_prune.pending.lock().unwrap().clear();
    store
        .write(&key, |tx| {
            tx.raise_history_version(f.runner.now())?;
            tx.event(json!({"event":"lineage_changed","lineage_id":session.lineage}));
            Ok(())
        })
        .unwrap();
    let first = store.snapshot(&key, step_in_flight).unwrap();
    assert_eq!(first, Some(((old_head + KEPT + 11) as u64, 0)));
    let live = poll_first(&f, json!("live")).await;
    assert_eq!(live[0]["event"]["mid"], "pending-mid");
    let before = positions(&f.store, &key);
    f.runner.prune_queued_events().await;
    assert_eq!(positions(&f.store, &key), before);
    assert!(store.event_prune.pending.lock().unwrap().contains_key(&key));

    let control = |value: Value| {
        store
            .write(&key, |tx| {
                let (_, mut transport) = tx.transport()?;
                transport["canonical_controls"]["pending-mid"] = value;
                tx.put_transport(&transport)?;
                Ok(())
            })
            .unwrap();
    };
    control(Value::Null);
    f.runner.prune_queued_events().await;
    let tail = positions(&f.store, &key);
    assert_eq!(tail.first(), Some(&(old_head + 13, 0)));
    assert_eq!(tail.len(), KEPT as usize + 1);
    assert!(tail.contains(&(old_head + KEPT + 11, 1)));
    control(pending);
    assert_eq!(poll_first(&f, json!("live")).await, live);
}

#[tokio::test]
async fn event_prune_keeps_the_newest_events_of_a_chat_whose_line_never_changes() {
    let f = fixture();
    let key = owner().session_ref().unwrap();
    f.call(&owner(), "session.send", send("prompt", "first"))
        .await
        .unwrap();
    f.handover_finished(&key).await;
    f.host.answer(&f.host.only(), "reply");
    f.observe(&key).await;
    let store = &f.runner.store;
    let lineage = f.runner.session(&key).unwrap().unwrap().lineage;
    let anchor = store.lineage_cursor(&key, &lineage).unwrap().unwrap();
    let place = |wal: i64| {
        json!(crate::runner::Cursor {
            wal_seq: wal as u64,
            sub_index: 0,
            ..anchor.clone()
        }
        .to_head())
    };
    let old_head = store.last_cursor(&key).unwrap().unwrap().wal_seq as i64;
    let newest = old_head + 700 + KEPT;
    legacy_rows(&f.store, &key, old_head + 1, newest, 0);
    let live = poll_first(&f, json!("live")).await;

    // Its first event queued the chat. From then on only the hourly look does.
    store.event_prune.pending.lock().unwrap().clear();
    f.runner.list_old_events_later();
    let looks = std::mem::take(&mut *f.runner.sweep_cleanups.lock().unwrap());
    assert_eq!(looks.len(), 1);
    for look in looks {
        look.await.unwrap();
    }
    f.runner.list_old_events_later();
    assert!(f.runner.sweep_cleanups.lock().unwrap().is_empty());

    let kept = positions(&f.store, &key);
    assert_eq!(kept.len(), KEPT as usize + 1);
    assert_eq!(kept[0], (anchor.wal_seq as i64, anchor.sub_index as i64));
    assert_eq!(
        (kept[1], *kept.last().unwrap()),
        ((old_head + 701, 0), (newest, 0))
    );
    // A reader whose place is gone is told to read anew. All others go on as before.
    let (binding, gone) = (owner(), json!({"from": place(old_head + 700)}));
    let refused = f.runner.subscribe(&binding, &gone).await.unwrap_err();
    assert_eq!(refused.code, "cursor_expired");
    assert_eq!(
        poll_first(&f, place(old_head + 701)).await[0]["cursor"],
        place(old_head + 702)
    );
    assert_eq!(poll_first(&f, json!("live")).await, live);
    assert!(!poll_first(&f, json!("start")).await.is_empty());
}
