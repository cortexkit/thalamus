//! A real HTTP client against a stand-in OpenCode server: the fill must use bounded
//! pages, check their identities, and produce the same numbers with pages or point reads
//! when the underlying rows agree.
use crate::runner::compaction::number_fill_tests::fill_state;
use crate::runner::compaction::number_fill_tests::forget_below_the_window;
use crate::runner::compaction::number_fill_tests::rows_are_the_whole_reads;
use crate::runner::compaction::rig::mid;
use crate::runner::compaction::rig::surface;
use crate::runner::compaction::rig::Rig;
use crate::runner::compaction::rig::Shape;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use serde_json::json;
use serde_json::Value;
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
    NoProgress,
    ReorderedWanted,
    MissingWanted,
    ThroughControl,
}

#[derive(Default)]
struct Calls {
    lists: Vec<(Option<String>, usize, Vec<String>)>,
    ids: Vec<String>,
    missing: Option<String>,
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
        let rows = rig.host.rows.lock().unwrap().clone();
        Self::install_rows(rig, reply, rows).await
    }

    async fn install_rows(rig: &Rig, reply: Reply, rows: Vec<Value>) -> Self {
        // Source position is the stand-in store's seq, not a message-id ordering.
        // Host-only control rows participate in that same sequence.
        let rows = Arc::new(rows);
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
                false,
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
        assert!((1..=72).contains(&limit), "unbounded fill request: {path}");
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
            Reply::NoProgress if first => {
                for (n, row) in page.iter_mut().enumerate() {
                    row["id"] = json!(format!("host-only-{n}"));
                }
            }
            Reply::ReorderedWanted if first => {
                page.swap(0, 1);
            }
            Reply::MissingWanted if first => {
                calls.missing = page[0]["id"].as_str().map(str::to_owned);
                page.remove(0);
            }
            Reply::ThroughControl if first => {
                page.truncate(21);
            }
            _ => {}
        }
        ("200 OK", json!({"data":page, "cursor":{"next":"not-used"}}))
    } else {
        let mid = path
            .strip_prefix("/api/session/session/message/")
            .expect("only list and by-id routes are used");
        calls.ids.push(mid.to_owned());
        if calls.missing.as_deref() == Some(mid) {
            return ("404 Not Found", json!({}));
        }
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
    page_session_with_ids(runner_entries, false).await
}

async fn page_session_with_ids(runner_entries: bool, nonlexical: bool) -> (Rig, u64) {
    let shape = Shape::Opencode2;
    let (system, tools) = surface();
    // The general mapping fixtures include fields predating the strip list. A modern
    // intake stores their served form; old unstripped copies deliberately stay held.
    let mut rows: Vec<_> = shape
        .turns(0, 25, 3, 1_000)
        .iter()
        .map(|row| {
            crate::runner::store::harness_content::served_message(
                crate::compaction::OPENCODE2_SERIALIZER_PROFILE,
                crate::neutral::reply_text::Cleaning::EverySign,
                row,
            )
            .unwrap()
        })
        .collect();
    if nonlexical {
        let first = rows[0]["id"].clone();
        rows[0]["id"] = rows[1]["id"].clone();
        rows[1]["id"] = first;
    }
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
    // The rig reads its pages through the OpenCode 2 content adapter.
    crate::runner_assembly::use_for_stand_in();
    let (rig, server, cut) = fill_with(Reply::Exact).await;
    {
        let calls = server.calls.lock().unwrap();
        assert_eq!(calls.lists.len() as u64, cut.div_ceil(64));
        assert!(calls.ids.is_empty(), "by-id requests: {:?}", calls.ids);
        assert!(calls.lists[0].0.is_some());
        assert_eq!(calls.lists[0].1, 72);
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
    // The rig reads its pages through the OpenCode 2 content adapter.
    crate::runner_assembly::use_for_stand_in();
    let (rig, server, cut) = fill_with(Reply::Short).await;
    {
        let calls = server.calls.lock().unwrap();
        assert_eq!(calls.lists.len() as u64, cut.div_ceil(64) + 1);
        assert_eq!(calls.lists[1].0.as_ref(), Some(&calls.lists[0].2[6]));
        assert_eq!(calls.lists[1].1, 65);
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
        let mut expected = calls.lists[0].2[64 - missing..64].to_vec();
        expected.sort();
        assert_eq!(actual, expected, "only the still-missing ids are read");
    }
    assert_eq!(rig.runner.number_fill_page_fallbacks(), 1);
    rows_are_the_whole_reads(&rig).await;
}

#[tokio::test]
async fn a_wrong_id_number_fill_page_falls_back_and_counts() {
    // The rig reads its pages through the OpenCode 2 content adapter.
    crate::runner_assembly::use_for_stand_in();
    falls_back(Reply::WrongId, 63).await;
}

#[tokio::test]
async fn a_refused_number_fill_cursor_falls_back_and_counts() {
    // The rig reads its pages through the OpenCode 2 content adapter.
    crate::runner_assembly::use_for_stand_in();
    falls_back(Reply::RefusedCursor, 64).await;
}

#[tokio::test]
async fn a_number_fill_page_error_falls_back_and_counts() {
    // The rig reads its pages through the OpenCode 2 content adapter.
    crate::runner_assembly::use_for_stand_in();
    falls_back(Reply::Error, 64).await;
}

#[tokio::test]
async fn an_empty_number_fill_page_falls_back_and_counts() {
    // The rig reads its pages through the OpenCode 2 content adapter.
    crate::runner_assembly::use_for_stand_in();
    falls_back(Reply::Empty, 64).await;
}

#[tokio::test]
async fn an_extra_number_fill_page_message_falls_back_and_counts() {
    // The rig reads its pages through the OpenCode 2 content adapter.
    crate::runner_assembly::use_for_stand_in();
    falls_back(Reply::Extra, 64).await;
}

#[tokio::test]
async fn a_bad_continuation_reads_only_the_number_fill_ids_still_missing() {
    // The rig reads its pages through the OpenCode 2 content adapter.
    crate::runner_assembly::use_for_stand_in();
    falls_back(Reply::ShortThenWrongId, 57).await;
}

#[tokio::test]
async fn number_fill_pages_do_not_bypass_the_intake_digest() {
    // The rig reads its pages through the OpenCode 2 content adapter.
    crate::runner_assembly::use_for_stand_in();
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

/// A message its host now stores differently than it was taken in can't be counted, and
/// reading it again would give the same body. The history below the window holding it
/// becomes a stretch whose numbers are unknown, fixed in the store, its walked rows
/// deleted; the fill completes, counts the session once, and doesn't come back every 30
/// seconds, as it does for a host that can't be read just now.
#[tokio::test]
async fn a_message_changed_in_the_host_store_makes_its_stretch_unknown() {
    // The rig reads its pages through the OpenCode 2 content adapter.
    crate::runner_assembly::use_for_stand_in();
    let (rig, cut) = page_session(false).await;
    let _server = Server::install(&rig, Reply::ChangedBody).await;
    rig.runner.number_fills().gate.allow(None);
    rig.runner.fill_numbers_now(&rig.key).await;
    assert!(fill_state(&rig).filled);
    assert_eq!(rig.runner.numbers_unfillable(), 1);
    let lineage = rig.runner.session(&rig.key).unwrap().unwrap().lineage;
    let stretches = rig
        .runner
        .store
        .read(&rig.key, |tx| tx.numbers_unknown(&lineage))
        .unwrap();
    assert_eq!(stretches.len(), 1, "{stretches:?}");
    let stretch = &stretches[0];
    assert_eq!(
        stretch.kind,
        crate::runner::store::number_unknown::Kind::Down
    );
    assert_eq!(stretch.cause, "unreadable");
    assert_eq!((stretch.last, stretch.low), (cut, 0), "{stretch:?}");
    let rows = rig
        .runner
        .store
        .read(&rig.key, |tx| tx.message_number_rows())
        .unwrap();
    assert!(
        rows.iter().all(|(ordinal, _, _)| !stretch.holds(*ordinal)),
        "a row inside the stretch is kept"
    );
}

#[tokio::test]
async fn number_fill_pages_skip_runner_written_ordinals_and_anchor_on_a_host() {
    // The rig reads its pages through the OpenCode 2 content adapter.
    crate::runner_assembly::use_for_stand_in();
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
        asked.retain(|id| expected.binary_search(id).is_ok());
        asked.dedup();
        assert_eq!(
            asked, expected,
            "every indexed host message appeared in a page"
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

fn interleaved_rows(rig: &Rig, cut: u64) -> Vec<Value> {
    let first = cut as usize - 64;
    let mut rows = Vec::new();
    let control = |where_: &str, kind: &str| {
        json!({
            "id":format!("host-only-{where_}-{kind}"), "type":kind,
            "time":{"created":1}
        })
    };
    for (n, row) in rig.host.rows.lock().unwrap().iter().enumerate() {
        if n == first {
            rows.extend([
                control("start", "idle"),
                control("start", "compaction"),
                control("start", "agent-switched"),
            ]);
        }
        if n == first + 16 {
            rows.extend([control("middle", "idle"), control("middle", "compaction")]);
        }
        rows.push(row.clone());
        if n == cut as usize - 1 {
            rows.extend([
                control("end", "idle"),
                control("end", "compaction"),
                control("end", "agent-switched"),
            ]);
        }
    }
    rows
}

#[tokio::test]
async fn interleaved_host_control_rows_fill_without_fallbacks_or_by_id_reads() {
    // The rig reads its pages through the OpenCode 2 content adapter.
    crate::runner_assembly::use_for_stand_in();
    let (rig, cut) = page_session(false).await;
    let server = Server::install_rows(&rig, Reply::Exact, interleaved_rows(&rig, cut)).await;
    rig.runner.number_fills().gate.allow(None);
    rig.runner.fill_numbers_now(&rig.key).await;
    assert!(fill_state(&rig).filled);
    assert_eq!(
        rig.runner.number_fill_page_fallbacks(),
        0,
        "host-only rows must not cause a page fallback"
    );
    {
        let calls = server.calls.lock().unwrap();
        assert_eq!(calls.lists.len() as u64, cut.div_ceil(64));
        assert!(calls.ids.is_empty());
        let first = &calls.lists[0];
        assert_eq!(first.1, 72);
        assert_eq!(first.2.len(), 72);
        assert_eq!(
            &first.2[..3],
            &[
                "host-only-start-idle",
                "host-only-start-compaction",
                "host-only-start-agent-switched"
            ]
        );
        assert_eq!(
            &first.2[69..],
            &[
                "host-only-end-idle",
                "host-only-end-compaction",
                "host-only-end-agent-switched"
            ]
        );
    }
    rows_are_the_whole_reads(&rig).await;
}

#[tokio::test]
async fn a_number_fill_page_continues_after_its_last_host_only_row() {
    // The rig reads its pages through the OpenCode 2 content adapter.
    crate::runner_assembly::use_for_stand_in();
    let (rig, cut) = page_session(false).await;
    let server =
        Server::install_rows(&rig, Reply::ThroughControl, interleaved_rows(&rig, cut)).await;
    rig.runner.number_fills().gate.allow(None);
    rig.runner.fill_numbers_now(&rig.key).await;
    assert!(fill_state(&rig).filled);
    assert_eq!(rig.runner.number_fill_page_fallbacks(), 0);
    {
        let calls = server.calls.lock().unwrap();
        assert_eq!(calls.lists.len() as u64, cut.div_ceil(64) + 1);
        assert_eq!(
            calls.lists[1].0.as_deref(),
            Some("host-only-middle-compaction")
        );
        assert_eq!(calls.lists[1].1, 56);
        assert!(calls.ids.is_empty());
    }
    rows_are_the_whole_reads(&rig).await;
}

#[tokio::test]
async fn number_fill_pages_follow_seq_not_lexical_message_ids() {
    // The rig reads its pages through the OpenCode 2 content adapter.
    crate::runner_assembly::use_for_stand_in();
    let (rig, cut) = page_session_with_ids(false, true).await;
    let server = Server::install(&rig, Reply::Exact).await;
    rig.runner.number_fills().gate.allow(None);
    rig.runner.fill_numbers_now(&rig.key).await;
    assert!(fill_state(&rig).filled);
    assert_eq!(rig.runner.number_fill_page_fallbacks(), 0);
    {
        let calls = server.calls.lock().unwrap();
        assert_eq!(calls.lists.len() as u64, cut.div_ceil(64));
        assert!(calls.ids.is_empty());
        assert!(calls
            .lists
            .iter()
            .any(|call| call.2.windows(2).any(|ids| ids[0] > ids[1])));
    }
    rows_are_the_whole_reads(&rig).await;
}

#[tokio::test]
async fn a_number_fill_page_with_no_wanted_ids_falls_back_with_no_progress_reason() {
    // The rig reads its pages through the OpenCode 2 content adapter.
    crate::runner_assembly::use_for_stand_in();
    let (rig, _server, _) = fill_with(Reply::NoProgress).await;
    assert_eq!(rig.runner.number_fill_page_fallbacks(), 1);
    let reasons = rig
        .runner
        .store
        .content
        .number_fill_pages
        .reasons
        .lock()
        .unwrap()
        .clone();
    assert_eq!(reasons.len(), 1);
    assert!(reasons[0].contains("no progress"), "{reasons:?}");
    rows_are_the_whole_reads(&rig).await;
}

#[tokio::test]
async fn wanted_ids_in_another_order_fall_back_with_the_index_order_reason() {
    // The rig reads its pages through the OpenCode 2 content adapter.
    crate::runner_assembly::use_for_stand_in();
    let (rig, _server, _) = fill_with(Reply::ReorderedWanted).await;
    assert_eq!(rig.runner.number_fill_page_fallbacks(), 1);
    let reasons = rig
        .runner
        .store
        .content
        .number_fill_pages
        .reasons
        .lock()
        .unwrap()
        .clone();
    assert_eq!(reasons.len(), 1);
    assert!(
        reasons[0].contains("wanted message order differs from the index"),
        "{reasons:?}"
    );
    assert!(
        reasons[0].contains("received msg_") && reasons[0].contains("expected msg_"),
        "{reasons:?}"
    );
    rows_are_the_whole_reads(&rig).await;
}

#[tokio::test]
async fn a_wanted_row_missing_from_the_host_still_returns_content_missing() {
    // The rig reads its pages through the OpenCode 2 content adapter.
    crate::runner_assembly::use_for_stand_in();
    let (rig, cut) = page_session(false).await;
    let _server = Server::install(&rig, Reply::MissingWanted).await;
    let lineage = rig.runner.session(&rig.key).unwrap().unwrap().lineage;
    let error = rig
        .runner
        .store
        .number_fill_entries_later(&rig.key, &lineage, cut - 63, cut)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("content_missing"), "{error}");
    assert_eq!(rig.runner.number_fill_page_fallbacks(), 1);
    let rows = rig
        .runner
        .store
        .read(&rig.key, |tx| tx.message_number_rows())
        .unwrap();
    assert!(rows.iter().all(|(ordinal, ..)| *ordinal > cut));
}

async fn replay_page(tool_messages: usize, gap: usize) -> (Rig, Vec<Value>) {
    let mut rows = Vec::new();
    let mut tools = Vec::new();
    for tool in 0..tool_messages {
        for _ in 0..gap {
            let n = rows.len();
            let mut row = Shape::Opencode2.prompt(n, 1_000 + n as u64).remove(0);
            if n % 2 == 1 {
                row["type"] = json!("assistant");
                row["time"]["completed"] = json!(1_001 + n as u64);
            }
            rows.push(row);
        }
        let n = rows.len();
        rows.extend(Shape::Opencode2.step(n, 1_000 + n as u64));
        tools.push((mid(n), format!("call_{n}"), tool));
    }
    let rows = rows
        .iter()
        .map(|row| {
            crate::runner::store::harness_content::served_message(
                crate::compaction::OPENCODE2_SERIALIZER_PROFILE,
                crate::neutral::reply_text::Cleaning::EverySign,
                row,
            )
            .unwrap()
        })
        .collect();
    let rig = Rig::new(Shape::Opencode2, rows).await;
    rig.runner.number_fills().gate.allow(Some(0));
    rig.index_with_host_digests(&[]);
    // The event order need not match transcript order. Reads may sort the messages
    // containing tool calls, but replay must emit the durable events in their original order.
    rig.runner
        .store
        .write(&rig.key, |tx| {
            for (mid, call, tool) in tools.iter().rev() {
                tx.event(json!({"event":{"type":"tool_started", "mid":mid,
                "tool_call_id":call, "started_at":tool}}));
            }
            Ok(())
        })
        .unwrap();
    let mut held = rig
        .runner
        .subscribe(&crate::runner::stand_in::owner(), &json!({"from":"start"}))
        .await
        .unwrap();
    let expected = rig.runner.poll(&mut held).unwrap();
    assert_eq!(
        expected
            .iter()
            .filter(|frame| frame["event"]["type"] == "tool_started")
            .count(),
        tool_messages
    );
    assert!(
        rig.runner.poll(&mut held).unwrap().is_empty(),
        "fixture must fit one replay page"
    );
    (rig, expected)
}

async fn replay_once(rig: &Rig) -> Result<Vec<Value>, crate::Error> {
    let mut subscription = rig
        .runner
        .subscribe(&crate::runner::stand_in::owner(), &json!({"from":"start"}))
        .await
        .unwrap();
    rig.runner.poll_later(&mut subscription).await
}

#[tokio::test]
async fn subscribe_replay_pages_skip_short_gaps_without_changing_frames() {
    // The rig reads its pages through the OpenCode 2 content adapter.
    crate::runner_assembly::use_for_stand_in();
    let (rig, expected) = replay_page(40, 2).await;
    let server = Server::install(&rig, Reply::Exact).await;
    assert_eq!(replay_once(&rig).await.unwrap(), expected);
    let calls = server.calls.lock().unwrap();
    assert!(calls.ids.is_empty(), "by-id requests: {:?}", calls.ids);
    assert_eq!(calls.lists.len(), 118_usize.div_ceil(72));
    assert!(calls.lists.len() <= 40_usize.div_ceil(72) + 1);
    assert_eq!(calls.lists[0].0.as_deref(), Some(mid(1).as_str()));
    assert!(calls.lists.iter().all(|call| call.1 == 72));
    assert_eq!(rig.runner.number_fill_page_fallbacks(), 0);
}

#[tokio::test]
async fn subscribe_replay_pages_fall_back_across_a_large_gap_without_changing_frames() {
    // The rig reads its pages through the OpenCode 2 content adapter.
    crate::runner_assembly::use_for_stand_in();
    let (rig, expected) = replay_page(2, 150).await;
    let server = Server::install(&rig, Reply::Exact).await;
    assert_eq!(replay_once(&rig).await.unwrap(), expected);
    let calls = server.calls.lock().unwrap();
    assert_eq!(calls.lists.len(), 2);
    assert_eq!(calls.ids, [mid(301)]);
    assert_eq!(rig.runner.number_fill_page_fallbacks(), 1);
}

#[tokio::test]
async fn subscribe_replay_pages_reuse_digest_checked_cached_bodies() {
    // The rig reads its pages through the OpenCode 2 content adapter.
    crate::runner_assembly::use_for_stand_in();
    let (rig, expected) = replay_page(8, 2).await;
    let server = Server::install(&rig, Reply::Exact).await;
    assert_eq!(replay_once(&rig).await.unwrap(), expected);
    assert_eq!(server.calls.lock().unwrap().lists.len(), 1);
    *server.calls.lock().unwrap() = Calls::default();
    assert_eq!(replay_once(&rig).await.unwrap(), expected);
    let calls = server.calls.lock().unwrap();
    assert!(calls.ids.is_empty());
    assert!(calls.lists.is_empty());
}

#[tokio::test]
async fn subscribe_replay_pages_refuse_changed_tool_bodies() {
    // The rig reads its pages through the OpenCode 2 content adapter.
    crate::runner_assembly::use_for_stand_in();
    let (rig, _) = replay_page(8, 2).await;
    let server = Server::install(&rig, Reply::ChangedBody).await;
    let error = replay_once(&rig).await.unwrap_err().to_string();
    assert!(error.contains("changed"), "{error}");
    assert_eq!(server.calls.lock().unwrap().lists.len(), 1);
}
