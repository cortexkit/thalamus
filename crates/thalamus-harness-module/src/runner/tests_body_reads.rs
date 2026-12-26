//! A message the harness can't serve right now (its server is briefly unreachable, or it
//! changed the message after the runner took it in) makes only the reads that need that
//! message wait or refuse: observation goes on, every other read is served, and the run
//! the message ends still ends. Here the session's messages live only on an OpenCode 2
//! server the runner reads them back from, a stand-in serving them from memory.
use crate::runner::stand_in::{fixture, owner, Fixture};
use crate::runner::tests::*;
use crate::runner::*;
use serde_json::json;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Mutex;
use store::harness_content::ContentLocator;

fn key() -> String {
    owner().session_ref().unwrap()
}

/// Messages a stand-in OpenCode 2 server serves, by message id.
pub(super) type Served = Arc<Mutex<HashMap<String, Value>>>;

/// A stand-in OpenCode 2 server on loopback that answers each message read from
/// `served`, or 404 when it holds no such message. Answers its port.
async fn message_server(served: Served) -> u16 {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                return;
            };
            let served = served.clone();
            tokio::spawn(async move {
                let mut pending = Vec::new();
                let mut chunk = [0u8; 4096];
                loop {
                    let Ok(read) = socket.read(&mut chunk).await else {
                        return;
                    };
                    if read == 0 {
                        return;
                    }
                    pending.extend_from_slice(&chunk[..read]);
                    while let Some(end) = pending.windows(4).position(|w| w == b"\r\n\r\n") {
                        let head = String::from_utf8_lossy(&pending[..end]).into_owned();
                        pending.drain(..end + 4);
                        // `GET /api/session/<session>/message/<id> HTTP/1.1`
                        let path = head.split(' ').nth(1).unwrap_or_default();
                        let mid = path.rsplit('/').next().unwrap_or_default();
                        let found = served.lock().unwrap().get(mid).cloned();
                        let (status, body) = match found {
                            Some(message) => ("200 OK", json!({"data": message}).to_string()),
                            None => ("404 Not Found", "{}".to_owned()),
                        };
                        let reply = format!("HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{body}", body.len());
                        if socket.write_all(reply.as_bytes()).await.is_err() {
                            return;
                        }
                    }
                }
            });
        }
    });
    port
}

/// A session with `turns` finished turns whose host messages live only on a stand-in
/// OpenCode 2 server the runner reads them back from. Answers what that server serves,
/// through which a test changes what the harness holds.
async fn hosted(f: &Fixture, turns: usize) -> Served {
    for turn in 0..turns {
        f.call(
            &owner(),
            "session.send",
            send(&format!("turn {turn}"), &format!("turn-{turn}")),
        )
        .await
        .unwrap();
        f.handover_finished(&key()).await;
        f.observe(&key()).await;
        answer(f, &format!("msg_reply_{turn}"), &format!("answer {turn}"));
        f.observe(&key()).await;
    }
    serve_messages(f).await
}

/// Serve the fixture's existing native messages from a separate loopback server.
pub(super) async fn serve_messages(f: &Fixture) -> Served {
    let served: Served = Default::default();
    for row in f.host.session(|s| s.rows.clone()) {
        served
            .lock()
            .unwrap()
            .insert(row["id"].as_str().unwrap().to_owned(), row);
    }
    let port = message_server(served.clone()).await;
    let server = format!("body-reads-{port}");
    crate::opencode2::publish_test_endpoint(
        &server,
        Some(thalamus_harness_opencode::http::ServerEndpoint {
            base_url: format!("http://127.0.0.1:{port}/"),
            password: "secret".into(),
        }),
    );
    let native = f.host.session(|s| s.native.clone());
    f.runner
        .store
        .write(&key(), |tx| {
            tx.put_content_locator(&ContentLocator::Opencode2 {
                session: native,
                server,
            })
        })
        .unwrap();
    // The runner held the bodies it took in before it knew where the harness keeps them.
    // Dropping them sends every read back to the harness, as for a session whose
    // locator was known from the start.
    f.store
        .with_conn(|c| {
            c.execute(
                "UPDATE harness_runner_entry SET raw=NULL WHERE session_ref=?1 AND origin='host'",
                [key()],
            )
        })
        .unwrap();
    f.runner.store.content.forget(&key());
    served
}

/// The host answers its running turn with message `id` saying `text`. Answers the
/// message; the test decides whether the harness's server holds it.
fn answer(f: &Fixture, id: &str, text: &str) -> Value {
    let created = f.clock.load(Ordering::SeqCst) + f.host.session(|s| s.rows.len()) as u64;
    let reply = json!({"id": id, "type": "assistant", "time": {"created": created, "completed": created},
        "finish": "stop", "content": [{"type": "text", "text": text}]});
    f.host.push(reply.clone());
    f.host.stop_turn(&f.host.only());
    reply
}

/// Store the host's newest message on the harness's server, as the host does.
fn store_newest(f: &Fixture, served: &Served) {
    let newest = f.host.session(|s| s.rows.last().unwrap().clone());
    served
        .lock()
        .unwrap()
        .insert(newest["id"].as_str().unwrap().to_owned(), newest);
}

/// The harness can't serve the session's newest reply for a while (an OpenCode 2 server
/// that doesn't answer, say). Observation goes on, reads that don't need that reply are
/// served, and once the harness serves it again the run it answered ends.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_newest_reply_the_harness_cant_serve_yet_holds_up_no_read_and_its_run_ends_once_it_can() {
    let f = fixture();
    let served = hosted(&f, 1).await;
    let sent = f
        .call(&owner(), "session.send", send("turn 1", "turn-1"))
        .await
        .unwrap();
    f.handover_finished(&key()).await;
    store_newest(&f, &served);
    // The host reports its answer before its server can serve it.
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

    served
        .lock()
        .unwrap()
        .insert("msg_reply_late".into(), reply);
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
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_newest_reply_the_harness_changed_still_lets_its_run_end() {
    let f = fixture();
    let served = hosted(&f, 1).await;
    let sent = f
        .call(&owner(), "session.send", send("turn 1", "turn-1"))
        .await
        .unwrap();
    f.handover_finished(&key()).await;
    store_newest(&f, &served);
    let mut reply = answer(&f, "msg_reply_changed", "the answer as reported");
    reply["content"][0]["text"] = json!("the answer as stored");
    served
        .lock()
        .unwrap()
        .insert("msg_reply_changed".into(), reply);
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

/// One operation through the runner's dispatch alone, without the fixture's own report.
async fn dispatch(f: &Fixture, method: &str, params: Value) -> Value {
    let body = json!({"method": method, "params": params}).to_string();
    let reply = f
        .runner
        .dispatch(&owner(), body.as_bytes())
        .await
        .unwrap_or_else(|refusal| panic!("{method} refused: {refusal:?}"));
    serde_json::from_str(&reply).unwrap()
}

/// A host store that is not running until released, or holds one read while intake
/// commits a batch. Reads before startup are counted even though they cannot succeed.
#[derive(Default)]
struct StartingStore {
    rows: Served,
    running: std::sync::atomic::AtomicBool,
    reads: std::sync::atomic::AtomicUsize,
    pause: Mutex<
        Option<(
            tokio::sync::oneshot::Sender<()>,
            tokio::sync::oneshot::Receiver<()>,
        )>,
    >,
}

impl store::harness_content::HarnessContent for StartingStore {
    fn profile(&self) -> &'static str {
        crate::compaction::OPENCODE2_SERIALIZER_PROFILE
    }

    fn messages(&self, mids: &[&str]) -> Result<HashMap<String, Value>, String> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        if !self.running.load(Ordering::SeqCst) {
            return Err("the OpenCode 2 server isn't running".into());
        }
        let rows = self.rows.lock().unwrap();
        Ok(mids
            .iter()
            .filter_map(|mid| Some(((*mid).into(), rows.get(*mid)?.clone())))
            .collect())
    }

    fn messages_later(
        self: Arc<Self>,
        mids: Vec<String>,
    ) -> futures_util::future::BoxFuture<'static, Result<HashMap<String, Value>, String>> {
        let rows = self.messages(&mids.iter().map(String::as_str).collect::<Vec<_>>());
        let pause = self.pause.lock().unwrap().take();
        Box::pin(async move {
            if let Some((entered, released)) = pause {
                let _ = entered.send(());
                released.await.expect("release the host read");
            }
            rows
        })
    }
}

fn endpoint_key(f: &Fixture) -> String {
    let Some(ContentLocator::Opencode2 { server, .. }) = f
        .runner
        .store
        .snapshot(&key(), |tx| tx.content_locator())
        .unwrap()
    else {
        panic!("the session has an OpenCode 2 store");
    };
    server
}

#[tokio::test]
async fn observation_waits_for_host_startup_then_delivers_on_the_first_ready_pass() {
    let f = fixture();
    f.host.delivered_steers.store(true, Ordering::SeqCst);
    let served = hosted(&f, 1).await;
    dispatch(&f, "session.send", send("running", "running")).await;
    f.handover_finished(&key()).await;
    f.observe(&key()).await;
    let server = endpoint_key(&f);
    let Some(crate::opencode2::Reach::Direct(endpoint)) =
        crate::opencode2::server_endpoint(&server)
    else {
        panic!("the fixture publishes a direct stand-in endpoint");
    };
    crate::opencode2::publish_test_endpoint(&server, None);
    let content = Arc::new(StartingStore {
        rows: served,
        ..Default::default()
    });
    f.runner.forget_cached_bodies(&key());
    f.runner.store.install_test_reader(&key(), content.clone());
    dispatch(
        &f,
        "session.send",
        json!({"prompt":"later", "send_id":"later",
        "delivery":["tool_result", "steer"]}),
    )
    .await;
    for _ in 0..3 {
        f.runner.observe(&key()).await;
    }
    assert_eq!(
        content.reads.load(Ordering::SeqCst),
        0,
        "startup must not try an unreadable body"
    );
    let rows_before_ready = f.host.session(|s| s.rows.len());
    assert!(
        !f.host
            .session(|s| s.rows.iter().any(|row| row.to_string().contains("later"))),
        "the send waits for its delivery choice"
    );

    // Discard any wake-up left by setup so only readiness can notify the watcher.
    let _ = futures_util::FutureExt::now_or_never(f.runner.wake.notified());
    content.running.store(true, Ordering::SeqCst);
    crate::opencode2::publish_test_endpoint(&server, Some(endpoint));
    f.runner.host_ready();
    assert!(
        futures_util::FutureExt::now_or_never(f.runner.wake.notified()).is_some(),
        "readiness must wake even a watcher that has not started yet"
    );
    f.runner.observe(&key()).await;
    assert_eq!(
        f.host.session(|s| s.rows.len()),
        rows_before_ready + 1,
        "the first ready pass delivers the waiting send; reads={}, sends={}, errors={:?}",
        content.reads.load(Ordering::SeqCst),
        serde_json::to_string(
            &f.runner
                .store
                .read(&key(), |tx| tx.live_sends::<SendRecord>())
                .unwrap()
        )
        .unwrap(),
        f.runner.observation_errors.lock().unwrap(),
    );
    assert!(
        content.reads.load(Ordering::SeqCst) > 0,
        "delivery needed the newest reply"
    );
}

#[tokio::test]
async fn recovery_retries_in_place_when_intake_advances_during_a_body_read() {
    let mut f = fixture();
    hosted(&f, 1).await;
    dispatch(&f, "session.send", send("running", "running")).await;
    f.handover_finished(&key()).await;
    f.host.push(
        json!({"id":"msg_step", "type":"assistant", "time":{"created":2000,"completed":2001},
        "finish":"tool-calls", "content":[{"type":"text","text":"still working"}]}),
    );
    f.runner.catch_up(&key()).await;
    f.restart();
    let content = Arc::new(StartingStore::default());
    content.running.store(true, Ordering::SeqCst);
    content.rows.lock().unwrap().extend(f.host.session(|s| {
        s.rows
            .iter()
            .map(|row| (row["id"].as_str().unwrap().to_owned(), row.clone()))
            .collect::<HashMap<_, _>>()
    }));
    f.runner.forget_cached_bodies(&key());
    f.runner.store.install_test_reader(&key(), content.clone());
    let (entered, reading) = tokio::sync::oneshot::channel();
    let (release, released) = tokio::sync::oneshot::channel();
    *content.pause.lock().unwrap() = Some((entered, released));
    let runner = f.runner.clone();
    let recovering = tokio::spawn(async move { runner.recover().await });
    tokio::time::timeout(std::time::Duration::from_secs(10), reading)
        .await
        .unwrap()
        .unwrap();
    // Commit a host backlog batch without starting a second observation. Recovery's
    // in-flight snapshot must be discarded, then retried against the new message.
    let mut guard = Some(
        f.runner
            .try_lock(&key())
            .expect("recovery must release the session lock for the host read"),
    );
    let row = json!({"id":"msg_backlog", "type":"assistant", "time":{"created":2002,"completed":2003},
        "finish":"tool-calls", "content":[{"type":"text","text":"backlog step"}]});
    content
        .rows
        .lock()
        .unwrap()
        .insert("msg_backlog".into(), row.clone());
    let batch = serde_json::from_value(json!({"lineage":f.runner.session(&key()).unwrap().unwrap().lineage,
        "messages":[{"mid":"msg_backlog", "digest":store::transcript::digest(&row), "message":row, "tags":[]}],
        "steps":[], "base":null})).unwrap();
    f.runner
        .batch_locked(&key(), batch, false, &mut guard, f.runner.dispatch_mark())
        .await
        .unwrap();
    drop(guard);
    release.send(()).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(10), recovering)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(
        f.runner.recovery_status()["pending"],
        json!([]),
        "a single intake race must finish without watcher backoff"
    );
}

/// Host message bodies are read back from the harness with no store connection held. On
/// OpenCode 2 each such read is an HTTP request to the one server every session shares: a
/// read that held the store's single writer would hold up every other session's intake,
/// sends and receipts until the server answered, and one that held a pooled read
/// connection would take one of the few the whole module reads through. Here the body
/// reads an observation pass, a model step and each kind of read make are counted by the
/// store connection held while the harness answers: none waits with one held.
#[tokio::test]
async fn no_body_read_waits_on_the_harness_with_a_store_connection_held() {
    let f = fixture();
    let served = hosted(&f, 10).await;
    let run_id = dispatch(&f, "send.status", json!({"send_id": "turn-9"})).await["run_id"]
        .as_str()
        .unwrap()
        .to_owned();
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
    f.handover_finished(&key()).await;
    store_newest(&f, &served);
    answer(&f, "msg_reply_10", "answer 10");
    store_newest(&f, &served);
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
