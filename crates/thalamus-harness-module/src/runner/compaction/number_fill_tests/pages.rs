//! A real HTTP client against a stand-in OpenCode server: the fill must use bounded
//! pages, check their identities, and fall back without changing any stored numbers.
use super::*;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use serde_json::json;
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[derive(Clone, Copy, PartialEq, Eq)]
enum Reply {
    Exact,
    Short,
    WrongId,
    RefusedCursor,
    Error,
    Empty,
    Extra,
    ChangedBody,
    ShortThenWrongId,
}

#[derive(Default)]
struct Calls {
    lists: Vec<(Option<String>, usize, Vec<String>)>,
    ids: Vec<String>,
}

struct Server {
    key: String,
    calls: Arc<Mutex<Calls>>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Server {
    fn drop(&mut self) {
        self.task.abort();
        crate::opencode2::publish_test_endpoint(&self.key, None);
    }
}

impl Server {
    async fn install(rig: &Rig, reply: Reply) -> Self {
        let rows = Arc::new(rig.host.rows.lock().unwrap().clone());
        let calls = Arc::new(Mutex::new(Calls::default()));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let key = format!("number-fill-pages-{address}");
        crate::opencode2::publish_test_endpoint(
            &key,
            Some(thalamus_harness_opencode::http::ServerEndpoint {
                base_url: format!("http://{address}/"),
                password: "private-test".into(),
            }),
        );
        rig.runner.store.content.forget(&rig.key);
        let reader = rig
            .runner
            .store
            .content
            .reader(
                &rig.key,
                &crate::runner::store::harness_content::ContentLocator::Opencode2 {
                    session: "session".into(),
                    server: key.clone(),
                },
                0,
            )
            .unwrap();
        rig.runner.store.install_test_reader(&rig.key, reader);
        let counted = calls.clone();
        let task = tokio::spawn(async move {
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                let rows = rows.clone();
                let calls = counted.clone();
                tokio::spawn(async move {
                    let mut request = Vec::new();
                    loop {
                        let mut chunk = [0; 4096];
                        let n = socket.read(&mut chunk).await.unwrap();
                        if n == 0 {
                            return;
                        }
                        request.extend_from_slice(&chunk[..n]);
                        if request.windows(4).any(|s| s == b"\r\n\r\n") {
                            break;
                        }
                    }
                    let request = String::from_utf8(request).unwrap();
                    let path = request.split_whitespace().nth(1).unwrap();
                    let (status, body) = respond(path, &rows, &mut calls.lock().unwrap(), reply);
                    let body = body.to_string();
                    let head = format!("HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n", body.len());
                    socket.write_all(head.as_bytes()).await.unwrap();
                    socket.write_all(body.as_bytes()).await.unwrap();
                });
            }
        });
        // The index rig initially keeps its input bodies. Release them through the
        // ordinary digest-checked maintenance pass so the fill must contact this host.
        let session = rig.runner.session(&rig.key).unwrap().unwrap();
        let codec = crate::runner::store::entry_codec::for_session(&session).unwrap();
        let mut after = None;
        loop {
            let released = rig
                .runner
                .store
                .release_held_later(&rig.key, codec, after, 256)
                .await
                .unwrap();
            assert!(!released.changed);
            match released.next {
                Some(next) => after = Some(next),
                None => break,
            }
        }
        *calls.lock().unwrap() = Calls::default();
        Self { key, calls, task }
    }
}

fn respond(path: &str, rows: &[Value], calls: &mut Calls, reply: Reply) -> (&'static str, Value) {
    if let Some(query) = path.strip_prefix("/api/session/session/message?") {
        let params: std::collections::HashMap<_, _> = query
            .split('&')
            .map(|p| p.split_once('=').unwrap())
            .collect();
        let limit: usize = params["limit"].parse().unwrap();
        assert!((1..=64).contains(&limit), "unbounded fill request: {path}");
        let previous = params.get("cursor").map(|cursor| {
            let decoded: Value =
                serde_json::from_slice(&URL_SAFE_NO_PAD.decode(cursor).unwrap()).unwrap();
            assert_eq!(decoded["order"], "asc");
            assert_eq!(decoded["direction"], "next");
            decoded["id"].as_str().unwrap().to_owned()
        });
        if previous.is_none() {
            assert_eq!(params["order"], "asc");
        }
        let from = previous.as_ref().map_or(0, |id| {
            rows.iter().position(|row| row["id"] == *id).unwrap() + 1
        });
        let mut page: Vec<_> = rows.iter().skip(from).take(limit).cloned().collect();
        let request = calls.lists.len();
        calls.lists.push((
            previous,
            limit,
            page.iter()
                .map(|row| row["id"].as_str().unwrap().to_owned())
                .collect(),
        ));
        let first = request == 0;
        match reply {
            Reply::Short if first => {
                page.truncate(7);
            }
            Reply::ShortThenWrongId if first => {
                page.truncate(7);
            }
            Reply::WrongId if first => {
                page[1]["id"] = json!("wrong-id");
            }
            Reply::ShortThenWrongId if request == 1 => {
                page[0]["id"] = json!("wrong-id");
            }
            Reply::RefusedCursor if first => {
                assert!(
                    calls.lists[0].0.is_some(),
                    "the rejected request must have a cursor"
                );
                return ("400 Bad Request", json!({"error":"cursor refused"}));
            }
            Reply::Error if first => {
                return ("500 Internal Server Error", json!({"error":"page failed"}));
            }
            Reply::Empty if first => {
                page.clear();
            }
            Reply::Extra if first => {
                page.push(rows[from + limit].clone());
            }
            Reply::ChangedBody if first => {
                page[0]["content"] = json!([{"type":"text", "text":"changed after intake"}]);
                page[0]["text"] = json!("changed after intake");
            }
            _ => {}
        }
        ("200 OK", json!({"data":page, "cursor":{"next":"not-used"}}))
    } else {
        let mid = path
            .strip_prefix("/api/session/session/message/")
            .expect("only list and by-id routes are used");
        calls.ids.push(mid.to_owned());
        match rows.iter().find(|row| row["id"] == mid) {
            Some(row) => ("200 OK", json!({"data":row})),
            None => ("404 Not Found", json!({})),
        }
    }
}

async fn fill_with(reply: Reply) -> (Rig, Server, u64) {
    let (rig, cut) = page_session(false).await;
    assert!(
        cut > 64,
        "the first page must start at an arbitrary predecessor"
    );
    let server = Server::install(&rig, reply).await;
    rig.runner.number_fills().gate.allow(None);
    rig.runner.fill_numbers_now(&rig.key).await;
    assert!(fill_state(&rig).filled);
    (rig, server, cut)
}

async fn page_session(runner_entries: bool) -> (Rig, u64) {
    let shape = Shape::Opencode2;
    let (system, tools) = surface();
    // The general mapping fixtures include fields predating the strip list. A modern
    // intake stores their served form; old unstripped copies deliberately stay held.
    let rows: Vec<_> = shape
        .turns(0, 25, 3, 1_000)
        .iter()
        .map(|row| {
            crate::runner::store::harness_content::served_message(
                crate::compaction::OPENCODE2_SERIALIZER_PROFILE,
                true,
                row,
            )
            .unwrap()
        })
        .collect();
    let extra: Vec<_> = (0..rows.len())
        .filter(|_| runner_entries)
        .map(|n| (n, "runner"))
        .collect();
    let mut rig = Rig::new(shape, rows).await;
    rig.runner.number_fills().gate.allow(Some(0));
    rig.index_with_host_digests(&extra);
    rig.set_up(&system, &tools).await;
    rig.hand_over(12).await;
    rig.step(&system, &tools).await;
    let cut = forget_below_the_window(&rig);
    (rig, cut)
}

#[tokio::test]
async fn a_number_fill_step_uses_one_list_request_and_no_by_id_reads() {
    let (rig, server, cut) = fill_with(Reply::Exact).await;
    {
        let calls = server.calls.lock().unwrap();
        assert_eq!(calls.lists.len() as u64, cut.div_ceil(64));
        assert!(calls.ids.is_empty(), "by-id requests: {:?}", calls.ids);
        assert!(calls.lists[0].0.is_some());
        assert_eq!(calls.lists[0].1, 64);
        assert!(
            calls.lists.last().unwrap().0.is_none(),
            "the first host message needs no cursor"
        );
    }
    assert_eq!(rig.runner.number_fill_page_fallbacks(), 0);
    rows_are_the_whole_reads(&rig).await;
}

#[tokio::test]
async fn a_short_number_fill_page_continues_after_its_last_message() {
    let (rig, server, cut) = fill_with(Reply::Short).await;
    {
        let calls = server.calls.lock().unwrap();
        assert_eq!(calls.lists.len() as u64, cut.div_ceil(64) + 1);
        assert_eq!(calls.lists[1].0.as_ref(), Some(&calls.lists[0].2[6]));
        assert_eq!(calls.lists[1].1, 57);
        assert!(calls.ids.is_empty());
    }
    assert_eq!(rig.runner.number_fill_page_fallbacks(), 0);
    rows_are_the_whole_reads(&rig).await;
}

async fn falls_back(reply: Reply, missing: usize) {
    let (rig, server, _) = fill_with(reply).await;
    {
        let calls = server.calls.lock().unwrap();
        assert_eq!(calls.ids.len(), missing);
        let mut actual = calls.ids.clone();
        actual.sort();
        let mut expected = calls.lists[0].2[64 - missing..].to_vec();
        expected.sort();
        assert_eq!(actual, expected, "only the still-missing ids are read");
    }
    assert_eq!(rig.runner.number_fill_page_fallbacks(), 1);
    rows_are_the_whole_reads(&rig).await;
}

#[tokio::test]
async fn a_wrong_id_number_fill_page_falls_back_and_counts() {
    falls_back(Reply::WrongId, 64).await;
}

#[tokio::test]
async fn a_refused_number_fill_cursor_falls_back_and_counts() {
    falls_back(Reply::RefusedCursor, 64).await;
}

#[tokio::test]
async fn a_number_fill_page_error_falls_back_and_counts() {
    falls_back(Reply::Error, 64).await;
}

#[tokio::test]
async fn an_empty_number_fill_page_falls_back_and_counts() {
    falls_back(Reply::Empty, 64).await;
}

#[tokio::test]
async fn an_extra_number_fill_page_message_falls_back_and_counts() {
    falls_back(Reply::Extra, 64).await;
}

#[tokio::test]
async fn a_bad_continuation_reads_only_the_number_fill_ids_still_missing() {
    falls_back(Reply::ShortThenWrongId, 57).await;
}

#[tokio::test]
async fn number_fill_pages_do_not_bypass_the_intake_digest() {
    let (rig, cut) = page_session(false).await;
    let _server = Server::install(&rig, Reply::ChangedBody).await;
    let lineage = rig.runner.session(&rig.key).unwrap().unwrap().lineage;
    let error = rig
        .runner
        .store
        .number_fill_entries_later(&rig.key, &lineage, cut - 63, cut)
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("served_bytes_changed"),
        "{error}"
    );
}

#[tokio::test]
async fn number_fill_pages_skip_runner_written_ordinals_and_anchor_on_a_host() {
    let (rig, cut) = page_session(true).await;
    let lineage = rig.runner.session(&rig.key).unwrap().unwrap().lineage;
    let indexed = rig
        .runner
        .store
        .snapshot(&rig.key, |tx| tx.number_fill_entries(&lineage, 1, cut))
        .unwrap();
    assert!(indexed.iter().any(|entry| entry.origin != "host"));
    let server = Server::install(&rig, Reply::Exact).await;
    rig.runner.number_fills().gate.allow(None);
    rig.runner.fill_numbers_now(&rig.key).await;
    assert!(fill_state(&rig).filled);
    {
        let calls = server.calls.lock().unwrap();
        assert!(calls.ids.is_empty());
        let mut asked: Vec<_> = calls
            .lists
            .iter()
            .flat_map(|call| call.2.iter().cloned())
            .collect();
        asked.sort();
        let mut expected: Vec<_> = indexed
            .iter()
            .filter(|e| e.origin == "host")
            .map(|e| e.mid.clone())
            .collect();
        expected.sort();
        assert_eq!(
            asked, expected,
            "no runner-written id or skipped host message"
        );
        let from = cut - 63;
        let previous = indexed
            .iter()
            .rev()
            .find(|e| e.ordinal < from && e.origin == "host")
            .unwrap();
        assert_eq!(calls.lists[0].0.as_deref(), Some(previous.mid.as_str()));
    }
    assert_eq!(rig.runner.number_fill_page_fallbacks(), 0);
    rows_are_the_whole_reads(&rig).await;
}
