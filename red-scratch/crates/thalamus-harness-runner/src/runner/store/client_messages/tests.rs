use super::*;
use crate::runner_snapshot::display::Delivery;
use crate::StoreAssembly;
use cortexkit_role_llm_runner::sealed::{PartRef, SealedPart, SealedThrough};
use serde_json::{json, Value};

const LINE: &str = "line";
const APP: &str = "module";

fn store() -> (tempfile::TempDir, super::super::Store) {
    let dir = tempfile::tempdir().unwrap();
    let (db, _) = crate::tests::open(&dir.path().join("store.db"));
    (dir, super::super::Store::open(db).unwrap())
}

/// What a move stored beside message `mid`.
fn brought(tx: &Tx<'_>, session: &str, mid: &str, sends: &[(&str, Option<&str>, Option<&str>)]) {
    let sends: Vec<Delivery> = sends
        .iter()
        .map(|(send_id, client, digest)| Delivery {
            sender: Some(APP.into()),
            send_id: Some((*send_id).into()),
            client_message_id: client.map(str::to_owned),
            marks: Default::default(),
            text_sha256: digest.map(str::to_owned),
            delivered_as: None,
            template: None,
            notice_maps: false,
            changed_by: Vec::new(),
        })
        .collect();
    let facts = serde_json::to_string(&sends).unwrap();
    let row = params![session, mid, facts];
    tx.tx
        .execute(
            "INSERT INTO harness_runner_imported_display VALUES (?1,'message',?2,?3)",
            row,
        )
        .unwrap();
}

fn entry(tx: &Tx<'_>, session: &str, mid: &str, ordinal: i64) {
    let row = params![session, LINE, ordinal, mid];
    for sql in [
        "INSERT INTO harness_runner_entry VALUES (?1,?2,?3,?4,1,'user',NULL,'host','d','d',NULL,NULL,NULL,1,1,NULL)",
        "INSERT INTO harness_runner_message_index SELECT ?1,?4,?3,1 WHERE ?2<>''",
    ] {
        tx.tx.execute(sql, row).unwrap();
    }
}

fn session(tx: &Tx<'_>, session: &str) {
    let row = params![session, json!({"lineage": LINE}).to_string()];
    let insert = "INSERT INTO harness_runner_session VALUES (?1,?2,1)";
    tx.tx.execute(insert, row).unwrap();
}

/// A send that `session` recorded and whose receipt names message `mid`.
fn recorded(tx: &Tx<'_>, session: &str, mid: &str, client: &str, text: &str) {
    let delivery = format!("{session}/{mid}");
    let receipt = json!({"state": {"state": "landed"}, "host_metadata": {"message_id": mid},
        "request": {"text": "", "text_sha256": delivery_text_sha256(text)}});
    let insert = "INSERT INTO harness_delivery(id,session,state,receipt,caller_namespace,caller_id)
         VALUES (?1,?2,'landed',?3,'rig',?1)";
    tx.tx
        .execute(insert, params![delivery, session, receipt.to_string()])
        .unwrap();
    let record = json!({"send_id": mid, "sender": APP, "client_message_id": client,
        "delivery_id": delivery, "fields": {"prompt": text}});
    let insert = "INSERT INTO harness_runner_send
         SELECT ?1,?2,1+(SELECT count(*) FROM harness_runner_send WHERE session_ref=?1),?3";
    tx.tx
        .execute(insert, params![session, mid, record.to_string()])
        .unwrap();
}

fn find(store: &super::super::Store, session: &str, send: &str, client: &str) -> Option<String> {
    store
        .message_named(session, LINE, &[APP], send, Some(client))
        .unwrap()
        .map(|message| message.mid)
}

#[test]
fn the_first_message_in_the_history_has_an_id_that_occurs_twice() {
    let (_dir, store) = store();
    store
        .write("chat", |tx| {
            // The first by name was undone, the second stands behind the third.
            for (mid, send) in [("a", "s1"), ("b", "s2"), ("c", "s3")] {
                brought(tx, "chat", mid, &[(send, Some("typed"), Some(mid))]);
            }
            entry(tx, "chat", "c", 4);
            entry(tx, "chat", "b", 9);
            fill(tx.tx, "chat", LINE, true)
        })
        .unwrap();
    assert_eq!(find(&store, "chat", "other", "typed").as_deref(), Some("c"));
    // The same send is the surer sign.
    assert_eq!(find(&store, "chat", "s2", "typed").as_deref(), Some("b"));
    // The undone one's own send names it, and it isn't there: its app id still finds another.
    assert_eq!(find(&store, "chat", "s1", "none"), None);
}

/// A `send_id` is made for one session. A change of harness gives the chat another one, also
/// when the chat goes to another computer after that.
#[test]
fn a_send_id_counts_only_for_the_session_it_was_made_for() {
    let (_dir, store) = store();
    let fill_as = |from_another_computer: bool| {
        store
            .write("chat", |tx| {
                fill(tx.tx, "chat", LINE, from_another_computer)
            })
            .unwrap()
    };
    store
        .write("chat", |tx| {
            brought(tx, "chat", "own", &[("sent", None, None)]);
            brought(tx, "chat", "earlier", &[("before", Some("typed"), None)]);
            let moved = "INSERT INTO harness_runner_moved_message(session_ref,mid,written_at)
                 VALUES ('chat','earlier',1)";
            tx.tx.execute(moved, [])?;
            entry(tx, "chat", "own", 1);
            entry(tx, "chat", "earlier", 2);
            Ok(())
        })
        .unwrap();
    fill_as(false);
    assert_eq!(find(&store, "chat", "sent", "none"), None);
    fill_as(true);
    assert_eq!(find(&store, "chat", "sent", "none").as_deref(), Some("own"));
    assert_eq!(find(&store, "chat", "before", "none"), None);
    let typed = find(&store, "chat", "before", "typed");
    assert_eq!(typed.as_deref(), Some("earlier"));
}

/// A message whose sends nobody kept has only what stands beside it.
#[test]
fn a_moved_message_without_its_send_is_known_by_what_stands_beside_it() {
    let (_dir, store) = store();
    store
        .write("chat", |tx| {
            tx.tx.execute(
                "INSERT INTO harness_runner_moved_message
                 VALUES ('chat','m',1,'module','before','typed',NULL)",
                [],
            )?;
            entry(tx, "chat", "m", 1);
            fill(tx.tx, "chat", LINE, false)
        })
        .unwrap();
    let found = store
        .message_named("chat", LINE, &[APP], "new", Some("typed"))
        .unwrap()
        .unwrap();
    assert_eq!((found.mid.as_str(), found.text_sha256), ("m", None));
}

/// The first report of the harness gives the moved messages their numbers. A repeat before it
/// must not run a second turn.
#[test]
fn a_moved_message_counts_before_the_history_is_taken_in() {
    let (_dir, store) = store();
    let views = json!({"translated_seed": {"tail_mid": "tail"}});
    store
        .write("chat", |tx| {
            brought(tx, "chat", "m", &[("before", Some("typed"), None)]);
            tx.tx.execute(
                "INSERT INTO runner_compaction_session(session_ref,views,outbox,setup)
                 VALUES ('chat',?1,'{}','{}')",
                [views.to_string()],
            )?;
            tx.tx.execute(
                "INSERT INTO harness_runner_message_index VALUES ('chat','tail',8,1)",
                [],
            )?;
            fill(tx.tx, "chat", LINE, false)
        })
        .unwrap();
    assert_eq!(find(&store, "chat", "new", "typed").as_deref(), Some("m"));
    store
        .write("chat", |tx| {
            tx.tx
                .execute("DELETE FROM harness_runner_message_index", [])?;
            entry(tx, "chat", "tail", 8);
            Ok(())
        })
        .unwrap();
    assert_eq!(find(&store, "chat", "new", "typed"), None, "it was undone");
}

fn part(store: &str, name: &str, last: u64) -> SealedPart {
    let identity = PartRef::new(store, format!("{name}.part"), "incarnation");
    let through = SealedThrough::new(last, format!("m{last}"), last);
    SealedPart::new(identity, format!("s1.{last}"), 1, 0, through)
}

/// Three sessions of one chat, of which the first wrote in a part of its own: the chat was with
/// another module in between. `first` and `second` are left, at messages 4 and 8.
fn three_sessions() -> (tempfile::TempDir, super::super::Store) {
    let (dir, store) = store();
    three_sessions_in(&store);
    (dir, store)
}

fn three_sessions_in(store: &super::super::Store) {
    let parts = [part(HARNESSES, "p1", 4), part("other-store", "p1", 5)];
    store
        .write("first", |tx| tx.start_closed_part("p1", 1, 0, &[], 1))
        .unwrap();
    store
        .write("first", |tx| {
            tx.move_closed_through("p1", None, &parts[0], 1)?.unwrap();
            session(tx, "first");
            super::super::closed_parts::leave(tx.tx, "first", 4)
        })
        .unwrap();
    store
        .write("second", |tx| {
            tx.start_closed_part("p2", 6, 0, &parts, 1)?;
            session(tx, "second");
            super::super::closed_parts::leave(tx.tx, "second", 8)
        })
        .unwrap();
    store
        .write("third", |tx| tx.join_closed_part("p2", 9, 8, &parts, &[]))
        .unwrap();
}

#[test]
fn a_closed_message_is_found_in_the_session_that_recorded_it() {
    let (_dir, store) = three_sessions();
    store
        .write("first", |tx| {
            recorded(tx, "first", "f3", "in-first", "Words");
            entry(tx, "first", "f3", 3);
            // Its receipt names a message that was undone, or never written.
            recorded(tx, "first", "gone", "undone", "Words");
            Ok(())
        })
        .unwrap();
    store
        .write("second", |tx| {
            recorded(tx, "second", "s7", "in-second", "Words");
            entry(tx, "second", "s7", 7);
            // This one moved on to the third session, where an undo removed it.
            recorded(tx, "second", "s9", "moved-on", "Words");
            entry(tx, "second", "s9", 9);
            Ok(())
        })
        .unwrap();
    let find = |client: &str| {
        store
            .message_named("third", LINE, &[APP], "new", Some(client))
            .unwrap()
    };
    let found = find("in-first").unwrap();
    assert_eq!(found.mid, "f3");
    assert_eq!(
        found.fields.unwrap()["prompt"],
        "Words",
        "the request as the caller made it"
    );
    assert_eq!(find("in-second").unwrap().mid, "s7");
    for client in ["undone", "moved-on", "never"] {
        assert_eq!(find(client), None, "{client}");
    }
    let other = store
        .message_named("third", LINE, &["another"], "new", Some("in-first"))
        .unwrap();
    assert_eq!(other, None, "another sender's id");
}

/// A message that a change of harness brought into a session and that closed there has the id
/// it got there, not the one its first session knew it by.
#[test]
fn a_message_that_moved_and_then_closed_has_its_newest_id() {
    let (_dir, store) = three_sessions();
    let digest = delivery_text_sha256("Words");
    store
        .write("second", |tx| {
            // The second session had received it as message 7 of the chat.
            brought(tx, "second", "new", &[("s", Some("typed"), Some(&digest))]);
            entry(tx, "second", "new", 7);
            fill(tx.tx, "second", LINE, false)
        })
        .unwrap();
    store
        .write("first", |tx| {
            recorded(tx, "first", "old", "typed", "Words");
            entry(tx, "first", "old", 5);
            Ok(())
        })
        .unwrap();
    let found = store
        .message_named("third", LINE, &[APP], "again", Some("typed"))
        .unwrap()
        .unwrap();
    assert_eq!(found.mid, "new");
    assert_eq!(found.fields.unwrap()["prompt"], "Words", "from its send");
}

/// Every statement of a lookup uses an index: a chat can have more sends and messages than a
/// send could wait for.
#[test]
fn a_lookup_reads_no_table_through() {
    let (_dir, store) = store();
    let plan = |sql: &str| -> Vec<String> {
        store
            .snapshot("chat", |tx| {
                let mut statement = tx.tx.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?;
                let given = vec![Value::Null.to_string(); statement.parameter_count()];
                let rows =
                    statement.query_map(rusqlite::params_from_iter(given), |row| row.get(3))?;
                rows.collect()
            })
            .unwrap()
    };
    let locator = "SELECT first FROM harness_runner_closed_part p
         WHERE json_extract(p.reference,'$.locator')=?1";
    for (sql, seeks) in [
        (
            BROUGHT,
            vec!["harness_runner_client_message USING PRIMARY KEY (session_ref=? AND sender=? AND named_by=? AND id=?)"],
        ),
        (
            RECORDED,
            vec![
                "s USING INDEX harness_runner_send_client (session_ref=? AND <expr>=?)",
                "d USING INDEX sqlite_autoindex_harness_delivery_1 (id=?)",
            ],
        ),
        (
            LEFT_SESSIONS,
            vec!["harness_runner_closed_session USING INDEX harness_runner_closed_session_part (part=?)"],
        ),
        (
            MOVED_TAIL,
            vec!["runner_compaction_session USING"],
        ),
        (
            locator,
            vec!["p USING INDEX harness_runner_closed_part_locator (<expr>=?)"],
        ),
        (
            FILL,
            vec![
                "d USING PRIMARY KEY (session_ref=? AND kind=?)",
                "m USING",
                "d USING PRIMARY KEY (session_ref=? AND kind=? AND id=?)",
                "e USING",
                "w USING PRIMARY KEY (session_ref=? AND mid=?)",
            ],
        ),
    ] {
        let plan = plan(sql);
        for seek in seeks {
            assert!(
                plan.iter().any(|step| step.starts_with(&format!("SEARCH {seek}"))),
                "{seek}: {plan:?}"
            );
        }
        // Only the members of one row, or the rows a search before it found.
        let scans = plan.iter().filter(|step| step.starts_with("SCAN"));
        let scans: Vec<_> = scans
            .filter(|step| !["SCAN f VIRTUAL", "SCAN k", "SCAN b", "SCAN 2-ROW VALUES"]
                .iter()
                .any(|own| step.starts_with(own)))
            .collect();
        assert!(scans.is_empty(), "{scans:?}");
    }
}

/// A build that doesn't know the `thalamus_client_messages` migrations opens a store that has
/// them, and what either build wrote is found afterwards: the index covers the sends that were there and the ones an older build
/// adds.
#[test]
fn a_store_from_before_the_table_gets_it_and_the_build_before_still_opens_the_store() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.db");
    let descriptor = serde_json::from_value(crate::tests::ack(&path).storage.unwrap()).unwrap();
    let known = |namespace: &str| namespace != "thalamus_client_messages";
    let open_before = || {
        let db = crate::removals::open(&descriptor).unwrap();
        for (namespace, chain) in crate::store_schema::CHAINS {
            if known(namespace) {
                thalamus_high_water::restore_install::apply(&db, namespace, chain).unwrap();
            }
        }
        super::super::Store::open(std::sync::Arc::new(db)).unwrap()
    };
    let send = |store: &super::super::Store, mid: &str, client: &str, at: i64| {
        store
            .write("first", |tx| {
                recorded(tx, "first", mid, client, "Words");
                entry(tx, "first", mid, at);
                Ok(())
            })
            .unwrap();
    };
    let old = open_before();
    three_sessions_in(&old);
    send(&old, "f2", "before", 2);
    drop(old);

    let (db, ledger) = crate::tests::open(&path);
    let store = super::super::Store::open(db).unwrap();
    assert_eq!(
        find(&store, "third", "new", "before").as_deref(),
        Some("f2")
    );
    drop((store, ledger));

    let old = open_before();
    send(&old, "f3", "meanwhile", 3);
    drop(old);
    let (db, _ledger) = crate::tests::open(&path);
    let store = super::super::Store::open(db).unwrap();
    for (client, mid) in [("before", "f2"), ("meanwhile", "f3")] {
        let found = find(&store, "third", "new", client);
        assert_eq!(found.as_deref(), Some(mid), "{client}");
    }
}
