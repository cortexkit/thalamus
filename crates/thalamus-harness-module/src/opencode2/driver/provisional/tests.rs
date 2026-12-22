use super::*;
use crate::runner::stand_in::{fixture, owner, Fixture};
use crate::runner::store::harness_content::ContentLocator;
use crate::runner::store::Store;
use crate::StoreAssembly;
use serde_json::json;
use thalamus_harness_opencode::http::ServerEndpoint;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

const CUT: &str = "msg_cut";
const NEXT: &str = "msg_next_answer";

enum Settlement {
    NoFinish,
    Aborted,
    AlreadyStopped,
}

struct Rig {
    fixture: Fixture,
    hosted: TestDriver,
    reference: String,
    client: Arc<Client>,
    server: String,
    store: Store,
    settled: Value,
}

impl Drop for Rig {
    fn drop(&mut self) {
        crate::opencode2::publish_test_endpoint(&self.server, None);
    }
}

impl Rig {
    async fn start(already_listed: bool) -> Self {
        Self::start_with_settlement(already_listed, Settlement::NoFinish).await
    }

    async fn start_with_settlement(already_listed: bool, settlement: Settlement) -> Self {
        let fixture = fixture();
        let binding = owner();
        let reference = binding.session_ref().unwrap();
        fixture
            .call(
                &binding,
                "session.send",
                json!({"prompt": "first", "send_id": "first",
                    "model": {"provider": "anthropic", "model": "claude-opus-5"}}),
            )
            .await
            .unwrap();
        fixture.handover_finished(&reference).await;
        let prompt = fixture.host.session(|session| session.rows[0].clone());
        let hosted = TestDriver::hosting(&fixture.runner, &reference);
        let cut = json!({"id": CUT, "type": "assistant", "time": {"created": 1}, "content": [
            {"id": "prt_call", "type": "tool", "callID": "call_1", "tool": "bash",
                "state": {"status": "running", "input": {}}}
        ]});
        let mut interrupted = cut.clone();
        interrupted["content"][0]["state"]["status"] = json!("error");
        interrupted["content"][0]["state"]["error"] = json!("interrupted");
        let mut settled = interrupted.clone();
        settled["time"]["completed"] = json!(2);
        if !matches!(settlement, Settlement::NoFinish) {
            settled["finish"] = json!("error");
            settled["error"] = json!({"type": "aborted", "message": "Step interrupted"});
        }
        let already_stopped = matches!(settlement, Settlement::AlreadyStopped);
        let cut = if already_stopped {
            settled.clone()
        } else {
            cut
        };
        let endpoint = serve(already_listed, prompt, interrupted, settled.clone()).await;
        let server = endpoint.base_url.clone();
        crate::opencode2::publish_test_endpoint(&server, Some(endpoint.clone()));
        let store = Store::open(fixture.store.clone()).unwrap();
        store
            .write(&reference, |tx| {
                tx.put_content_locator(&ContentLocator::Opencode2 {
                    session: hosted.native.clone(),
                    server: server.clone(),
                })
            })
            .unwrap();
        let lineage = fixture.runner.session(&reference).unwrap().unwrap().lineage;
        let stored = Box::pin(store_rows(
            &fixture.runner,
            &reference,
            &lineage,
            vec![cut.clone()],
            fixture.runner.dispatch_mark(),
            &|_, _| Ok(()),
            None,
            false,
            Some(2),
        ))
        .await
        .unwrap();
        if already_stopped {
            assert!(stored.abandoned.is_empty());
        } else {
            assert_eq!(stored.abandoned, [CUT]);
        }
        let newest = fixture.runner.newest_reply(&reference).unwrap().unwrap();
        assert_eq!(newest.mid, CUT);
        assert!(fixture
            .runner
            .host_body_unchanged(&reference, &cut, &newest.digest)
            .unwrap());
        hosted.driver.host.transcripts.lock().await.keep(
            &hosted.native,
            crate::opencode2::Held::new(vec![cut], true, Some(2)),
        );
        Self {
            fixture,
            hosted,
            reference,
            client: Arc::new(Client::new(endpoint).unwrap()),
            server,
            store,
            settled,
        }
    }
}

/// The list request is the point at which OpenCode settles the old reply and makes the
/// next answer visible. Point reads before that request see the still-unfinished reply.
async fn serve(
    mut listed: bool,
    prompt: Value,
    interrupted: Value,
    settled: Value,
) -> ServerEndpoint {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let next_prompt = json!({"id": "msg_next_prompt", "type": "user", "text": "next",
        "time": {"created": 3}});
    let next_reply = json!({"id": NEXT, "type": "assistant", "finish": "stop",
        "time": {"created": 4, "completed": 5}, "content": [{"type": "text", "text": "answer"}]});
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let mut reader = BufReader::new(&mut socket);
            let mut request = String::new();
            reader.read_line(&mut request).await.unwrap();
            let mut header = String::new();
            loop {
                if reader.read_line(&mut header).await.unwrap() == 0 || header == "\r\n" {
                    break;
                }
                header.clear();
            }
            let path = request.split_whitespace().nth(1).unwrap();
            let row = if let Some(query) = path.split_once("/message?").map(|(_, query)| query) {
                listed = true;
                if query.contains("order=desc") {
                    Some(json!([next_reply, next_prompt, settled, prompt]))
                } else {
                    // A transcript page reads its messages in runs, oldest first.
                    assert!(
                        query.contains("order=asc"),
                        "unexpected message read: {path}"
                    );
                    Some(json!([prompt, settled, next_prompt, next_reply]))
                }
            } else if path == "/api/session/active" {
                Some(json!({}))
            } else if path.ends_with("/msg_cut") {
                Some(if listed { &settled } else { &interrupted }.clone())
            } else {
                let mid = path.rsplit('/').next().unwrap();
                [&prompt, &next_prompt, &next_reply]
                    .into_iter()
                    .find(|row| row["id"] == mid)
                    .cloned()
            };
            let (status, body) = match row {
                Some(row) => ("200 OK", json!({"data": row}).to_string()),
                None => ("404 Not Found", "{}".into()),
            };
            let reply = format!("HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len());
            socket.write_all(reply.as_bytes()).await.unwrap();
        }
    });
    ServerEndpoint {
        base_url: format!("http://127.0.0.1:{port}/"),
        password: "unused".into(),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pass_retakes_the_settled_cut_reply_before_indexing_the_next_answer() {
    let rig = Box::pin(Rig::start(false)).await;
    let runner = &rig.fixture.runner;
    let pass = Box::pin(rig.hosted.driver.pass_on_server(
        runner.clone(),
        rig.client.clone(),
        &rig.hosted.native,
        rig.reference.clone(),
        true,
    ))
    .await
    .unwrap();
    assert!(pass.handed);
    let newest = runner.newest_reply(&rig.reference).unwrap().unwrap();
    assert_eq!(newest.mid, NEXT, "the pass did not index the next answer");
    let entry = rig
        .store
        .snapshot(&rig.reference, |tx| tx.entry_by_mid(&newest.lineage, CUT))
        .expect("the cut reply is not readable after the next answer was indexed")
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&entry.raw).unwrap(),
        rig.settled
    );
}

#[tokio::test]
async fn the_first_check_retakes_a_cut_reply_completed_with_an_aborted_error() {
    let rig = Box::pin(Rig::start_with_settlement(true, Settlement::Aborted)).await;
    let runner = &rig.fixture.runner;
    let before = runner.newest_reply(&rig.reference).unwrap().unwrap();
    let changed = Box::pin(rig.hosted.driver.check_newest_reply(
        runner,
        &rig.client,
        &rig.hosted.native,
        &rig.reference,
        runner.dispatch_mark(),
    ))
    .await
    .unwrap();
    assert!(changed, "the incomplete body was left pinned after startup");
    let after = runner.newest_reply(&rig.reference).unwrap().unwrap();
    assert_eq!(after.mid, before.mid);
    assert_ne!(after.digest, before.digest);
    assert!(runner
        .host_body_unchanged(&rig.reference, &rig.settled, &after.digest)
        .unwrap());
}

#[tokio::test]
async fn the_first_check_does_not_rewrite_a_reply_already_taken_final_after_a_stop() {
    let rig = Box::pin(Rig::start_with_settlement(true, Settlement::AlreadyStopped)).await;
    let runner = &rig.fixture.runner;
    let binding = owner();
    let read = || {
        rig.fixture.call(
            &binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 4}),
        )
    };
    let before_rows = read().await.unwrap();
    let before = runner.newest_reply(&rig.reference).unwrap().unwrap();
    assert!(runner
        .host_body_unchanged(&rig.reference, &rig.settled, &before.digest)
        .unwrap());

    let changed = Box::pin(rig.hosted.driver.check_newest_reply(
        runner,
        &rig.client,
        &rig.hosted.native,
        &rig.reference,
        runner.dispatch_mark(),
    ))
    .await
    .unwrap();
    assert!(!changed, "startup rewrote an already final reply");
    assert_eq!(runner.newest_reply(&rig.reference).unwrap(), Some(before));
    assert_eq!(read().await.unwrap(), before_rows);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reader_at_retake_publication_cannot_get_the_old_kept_reply() {
    let rig = Box::pin(Rig::start(true)).await;
    let runner = &rig.fixture.runner;
    let driver = &rig.hosted.driver;
    let native = &rig.hosted.native;
    let (published, read_at_publication) = tokio::sync::oneshot::channel();
    let (read, resume) = tokio::sync::oneshot::channel();
    *driver.retake_pause.lock().unwrap() = Some(RetakePause { published, resume });
    let (retaken, ()) = tokio::join!(
        Box::pin(driver.check_newest_reply(
            runner,
            &rig.client,
            native,
            &rig.reference,
            runner.dispatch_mark(),
        )),
        async {
            read_at_publication.await.unwrap();
            let reply = runner.newest_reply(&rig.reference).unwrap().unwrap();
            // A transcript read selects its kept body under this lock; if none is
            // kept, it reads the server instead.
            let reading = driver.host.transcripts.lock().await.reading(native);
            let _reading = reading.lock().await;
            let kept = driver
                .host
                .transcripts
                .lock()
                .await
                .held
                .get(native)
                .and_then(|(held, _)| held.rows.iter().find(|row| row["id"] == CUT).cloned());
            let body = match kept {
                Some(row) => (*row).clone(),
                None => rig.client.message(native, CUT).await.unwrap().unwrap(),
            };
            assert!(
                runner
                    .host_body_unchanged(&rig.reference, &body, &reply.digest)
                    .unwrap(),
                "the published digest does not match the body a transcript read sees"
            );
            read.send(()).unwrap();
        },
    );
    assert!(retaken.unwrap());
}
