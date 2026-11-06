//! Host message bodies are read back from the harness's store with no store connection
//! held. On OpenCode 2 each such read is an HTTP request to the one server every session
//! shares: a read that held the store's single writer would hold up every other
//! session's intake, sends and receipts until the server answered, and one that held a
//! pooled read connection would take one of the few the whole module reads through.
//!
//! A message the harness can't serve right now (its server is briefly unreachable, or it
//! changed the message after the runner took it in) makes only the reads that need that
//! message wait or refuse: observation goes on, every other read is served, and the run
//! the message ends still ends.
use super::*;
use store::harness_content::{put_test_message, test_database, ContentLocator};

fn key() -> String {
    owner().session_ref().unwrap()
}

/// A session with `turns` finished turns whose host messages live only in an OpenCode
/// database the runner reads them back from, the way an OpenCode 2 session's live only
/// on its server. Answers the database's connection, through which a test changes what
/// the harness holds, the folder holding it, and the last turn's run id.
async fn hosted(f: &Fixture, turns: usize) -> (rusqlite::Connection, tempfile::TempDir, String) {
    let mut run_id = String::new();
    for turn in 0..turns {
        let sent = f
            .call(
                &owner(),
                "session.send",
                send(&format!("turn {turn}"), &format!("turn-{turn}")),
            )
            .await
            .unwrap();
        run_id = sent["run_id"].as_str().unwrap().to_owned();
        answer(f, &format!("msg_reply_{turn}"), &format!("answer {turn}"));
        f.observe(&key()).await;
    }
    let native = f.host.session(|s| s.native.clone());
    let rows: Vec<Value> = f.host.session(|s| {
        s.rows
            .iter()
            .map(|row| serde_json::from_str(row).unwrap())
            .collect()
    });
    let dir = tempfile::tempdir().unwrap();
    let (database, harness) = test_database(dir.path(), &native, &rows);
    f.runner
        .store
        .write(&key(), |tx| {
            tx.put_content_locator(&ContentLocator::Opencode {
                database,
                session: native,
            })
        })
        .unwrap();
    // The runner held the bodies it took in before it knew where the harness keeps them.
    // Dropping them sends every read back to the harness, as for an OpenCode 2 session.
    f.store
        .with_conn(|c| {
            c.execute(
                "UPDATE harness_runner_entry SET raw=NULL WHERE session_ref=?1 AND origin='host'",
                [key()],
            )
        })
        .unwrap();
    f.runner.store.content.forget(&key());
    (harness, dir, run_id)
}

/// The host answers its running turn with message `id` saying `text`, in the shape
/// OpenCode's own reader serves it (every part names its message and session). Answers
/// the message; the test decides whether the harness's database holds it.
fn answer(f: &Fixture, id: &str, text: &str) -> Value {
    let host = f.host.only();
    let mut sessions = f.host.sessions.lock().unwrap();
    let session = sessions.get_mut(&host).unwrap();
    let parent = session
        .rows
        .iter()
        .rev()
        .map(|row| serde_json::from_str::<Value>(row).unwrap())
        .find(|row| row["info"]["role"] == "user")
        .map(|row| row["info"]["id"].clone())
        .unwrap();
    let created = 2_000_000 + session.rows.len() as u64;
    let reply = json!({"info":{"id":id,"sessionID":session.native,"role":"assistant","parentID":parent,
        "finish":"stop","path":{"cwd":"/project","root":"/project"},"time":{"created":created,"completed":created}},
        "parts":[{"id":format!("{id}-text"),"sessionID":session.native,"messageID":id,"type":"text","text":text}]});
    session.rows.push(reply.to_string());
    session.busy = false;
    reply
}

/// Store the host's newest message in the harness's database, as the host does.
fn store_newest(f: &Fixture, harness: &rusqlite::Connection) {
    let native = f.host.session(|s| s.native.clone());
    let newest: Value = f
        .host
        .session(|s| serde_json::from_str(s.rows.last().unwrap()).unwrap());
    put_test_message(harness, &native, &newest);
}

/// One operation through the runner's dispatch alone, without the fixture's own ingest.
async fn dispatch(f: &Fixture, method: &str, params: Value) -> Value {
    let body = json!({"method": method, "params": params}).to_string();
    let reply = f
        .runner
        .dispatch(&owner(), body.as_bytes())
        .await
        .unwrap_or_else(|refusal| panic!("{method} refused: {refusal:?}"));
    serde_json::from_str(&reply).unwrap()
}

/// The body reads an observation pass, a model step and each kind of read make, by the
/// store connection held while the harness answers: none waits with one held.
#[tokio::test]
async fn no_body_read_waits_on_the_harness_with_a_store_connection_held() {
    let f = fixture();
    let (harness, _dir, run_id) = hosted(&f, 10).await;
    let measured = |reads: &mut Vec<(&'static str, store::HeldReads)>,
                    what: &'static str,
                    before: store::HeldReads| {
        reads.push((what, store::held_body_reads() - before));
    };
    let mut reads = Vec::new();

    let before = store::held_body_reads();
    f.runner.observe(&key()).await;
    measured(&mut reads, "observation pass", before);

    let before = store::held_body_reads();
    f.runner.land_request_rides(&key(), None).await.unwrap();
    measured(&mut reads, "model step", before);

    let before = store::held_body_reads();
    let plain = dispatch(&f, "session.read", json!({"limit": 20})).await;
    measured(&mut reads, "plain page of 20", before);
    assert_eq!(plain["messages"].as_array().unwrap().len(), 20, "{plain}");

    let before = store::held_body_reads();
    let described = dispatch(
        &f,
        "session.read",
        json!({"limit": 20, "media": "descriptors"}),
    )
    .await;
    measured(&mut reads, "descriptors page of 20", before);
    assert_eq!(
        described["messages"].as_array().unwrap().len(),
        20,
        "{described}"
    );

    let before = store::held_body_reads();
    dispatch(&f, "session.head", json!({})).await;
    measured(&mut reads, "session.head", before);

    let before = store::held_body_reads();
    let status = dispatch(&f, "run.status", json!({"run_id": run_id})).await;
    measured(&mut reads, "run.status of an ended run", before);
    assert_eq!(status["state"], "completed", "{status}");

    // A turn whose answer ends its run in the pass that takes the answer in.
    let sent = f
        .call(&owner(), "session.send", send("turn 10", "turn-10"))
        .await
        .unwrap();
    store_newest(&f, &harness);
    answer(&f, "msg_reply_10", "answer 10");
    store_newest(&f, &harness);
    let before = store::held_body_reads();
    f.observe(&key()).await;
    measured(&mut reads, "pass ending a run", before);
    let status = dispatch(&f, "run.status", json!({"run_id": sent["run_id"]})).await;
    assert_eq!(status["state"], "completed", "{status}");

    eprintln!("body reads waiting on the harness, by store connection held: {reads:?}");
    for (what, counted) in &reads {
        assert_eq!(
            (counted.writer, counted.pool),
            (0, 0),
            "{what} read bodies from the harness with a store connection held: {counted:?}"
        );
    }
}

/// The harness can't serve the session's newest reply for a while (an OpenCode 2 server
/// that doesn't answer, say). Observation goes on, reads that don't need that reply are
/// served, and once the harness serves it again the run it answered ends.
#[tokio::test]
async fn a_newest_reply_the_harness_cant_serve_yet_holds_up_no_read_and_its_run_ends_once_it_can() {
    let f = fixture();
    let (harness, _dir, _) = hosted(&f, 1).await;
    let sent = f
        .call(&owner(), "session.send", send("turn 1", "turn-1"))
        .await
        .unwrap();
    store_newest(&f, &harness);
    // The host reports its answer before its store can serve it.
    let reply = answer(&f, "msg_reply_late", "late answer");
    f.observe(&key()).await;
    let failed = f
        .runner
        .observation_errors
        .lock()
        .unwrap()
        .get(&key())
        .cloned();
    assert!(failed.is_none(), "the observation failed: {failed:?}");
    let first_turn = f
        .call(
            &owner(),
            "session.read",
            json!({"from_ordinal": 1, "limit": 2}),
        )
        .await
        .unwrap();
    assert_eq!(
        first_turn["messages"].as_array().unwrap().len(),
        2,
        "{first_turn}"
    );
    f.call(&owner(), "session.head", json!({})).await.unwrap();
    let status = f
        .call(&owner(), "run.status", json!({"run_id": sent["run_id"]}))
        .await
        .unwrap();
    assert_eq!(status["state"], "active", "{status}");

    let native = f.host.session(|s| s.native.clone());
    put_test_message(&harness, &native, &reply);
    f.observe(&key()).await;
    let status = f
        .call(&owner(), "run.status", json!({"run_id": sent["run_id"]}))
        .await
        .unwrap();
    assert_eq!(status["state"], "completed", "{status}");
    let page = f.call(&owner(), "session.read", json!({})).await.unwrap();
    assert_eq!(page["messages"].as_array().unwrap().len(), 4, "{page}");
}

/// The harness changed the session's newest reply after the runner took it in, so it can
/// never be served under its id again. Reads that don't need it are still served, and
/// the run it answered still ends: once its host has stayed idle with nothing new for
/// the runner's stall limit (the idle backstop), instead of waiting for ever.
#[tokio::test]
async fn a_newest_reply_the_harness_changed_still_lets_its_run_end() {
    let f = fixture();
    let (harness, _dir, _) = hosted(&f, 1).await;
    let sent = f
        .call(&owner(), "session.send", send("turn 1", "turn-1"))
        .await
        .unwrap();
    store_newest(&f, &harness);
    let mut reply = answer(&f, "msg_reply_changed", "the answer as reported");
    reply["parts"][0]["text"] = json!("the answer as stored");
    let native = f.host.session(|s| s.native.clone());
    put_test_message(&harness, &native, &reply);
    f.observe(&key()).await;
    let failed = f
        .runner
        .observation_errors
        .lock()
        .unwrap()
        .get(&key())
        .cloned();
    assert!(failed.is_none(), "the observation failed: {failed:?}");
    f.call(&owner(), "session.head", json!({})).await.unwrap();
    let first_turn = f
        .call(
            &owner(),
            "session.read",
            json!({"from_ordinal": 1, "limit": 2}),
        )
        .await
        .unwrap();
    assert_eq!(
        first_turn["messages"].as_array().unwrap().len(),
        2,
        "{first_turn}"
    );
    f.runner.sweep().await;
    f.clock.fetch_add(300_001, Ordering::SeqCst);
    f.runner.sweep().await;
    let status = f
        .call(&owner(), "run.status", json!({"run_id": sent["run_id"]}))
        .await
        .unwrap();
    assert_eq!(status["state"], "interrupted", "{status}");
}
