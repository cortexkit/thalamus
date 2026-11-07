//! A message the harness can't serve right now (its server is briefly unreachable, or it
//! changed the message after the runner took it in) makes only the reads that need that
//! message wait or refuse: observation goes on, every other read is served, and the run
//! the message ends still ends. Here the session's messages live only on an OpenCode 2
//! server the runner reads them back from, a stand-in serving them from memory.
use super::*;
use crate::runner::stand_in::{fixture, owner, Fixture};
use std::collections::HashMap;
use std::sync::atomic::Ordering;
use store::harness_content::ContentLocator;

fn key() -> String {
    owner().session_ref().unwrap()
}

/// Messages a stand-in OpenCode 2 server serves, by message id.
type Served = Arc<Mutex<HashMap<String, Value>>>;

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
        answer(f, &format!("msg_reply_{turn}"), &format!("answer {turn}"));
        f.observe(&key()).await;
    }
    let served: Served = Default::default();
    for row in f.host.session(|s| s.rows.clone()) {
        served
            .lock()
            .unwrap()
            .insert(row["id"].as_str().unwrap().to_owned(), row);
    }
    let port = message_server(served.clone()).await;
    let server = format!("body-reads-{port}");
    crate::opencode2::publish_endpoint(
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
