//! The holder's connections to its host: reads share a few kept connections, a read whose
//! caller leaves mid-answer closes its own, and mutations never share one.
//!
//! A stand-in host on loopback counts the TCP connections it accepts and notes which
//! connection carried each request and which connections closed.

use super::*;
use crate::holder::host_calls::HostControl;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[test]
fn only_holder_pre_forward_refusals_carry_the_no_forward_marker() {
    let refused = Refusal {
        status: StatusCode::BAD_REQUEST,
        code: code::BAD_REQUEST,
        message: "bad input".into(),
    }
    .answer();
    assert_eq!(
        refused.headers().get("x-thalamus-not-forwarded").unwrap(),
        "true"
    );
    let admission = admission_refused(crate::holder::ops::OpRefusal {
        code: code::OP_CONFLICT,
        message: "already held".into(),
        blocking: None,
    });
    assert_eq!(
        admission.headers().get("x-thalamus-not-forwarded").unwrap(),
        "true"
    );
    let mut headers = header::HeaderMap::new();
    headers.insert(
        "x-thalamus-not-forwarded",
        header::HeaderValue::from_static("true"),
    );
    assert!(
        passed_on(&headers).is_empty(),
        "the server must not forge a holder proof"
    );
    assert!(json_answer(
        StatusCode::BAD_GATEWAY,
        &serde_json::json!({"error":"lost"})
    )
    .headers()
    .get("x-thalamus-not-forwarded")
    .is_none());
}

/// What the stand-in host saw.
#[derive(Default)]
struct Seen {
    /// Connections accepted; each is numbered from 1 in the order it was accepted.
    accepted: AtomicUsize,
    /// `(connection, method, path)` for every request, in arrival order.
    requests: Mutex<Vec<(usize, String, String)>>,
    /// Connections whose other end (the holder) closed.
    closed: Mutex<Vec<usize>>,
    /// Connections open now, and the most that were open at once.
    open: AtomicUsize,
    peak_open: AtomicUsize,
}

impl Seen {
    fn connection_of(&self, path: &str) -> Vec<usize> {
        self.requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, _, seen)| seen == path)
            .map(|(connection, _, _)| *connection)
            .collect()
    }

    async fn wait_closed(&self, connection: usize) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while !self.closed.lock().unwrap().contains(&connection) {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the holder never closed host connection {connection}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}

/// A host that keeps every connection open between requests, as OpenCode 2 does, and
/// answers:
/// - `/big`: the head of a 1 MB answer and its first 16 bytes, and never the rest;
/// - `/events`: the head of an event stream and its first event, and never more;
/// - `/slow`: `ok`, after 20 ms;
/// - `/then-drop`: `ok`, after which it reads the connection's next request and closes the
///   connection without answering it, as a host ending an idle connection just as a new
///   request goes out;
/// - anything else: `ok`.
async fn stand_in_host() -> (String, Arc<Seen>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let seen = Arc::new(Seen::default());
    let serving = seen.clone();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                continue;
            };
            let id = serving.accepted.fetch_add(1, Ordering::SeqCst) + 1;
            let open = serving.open.fetch_add(1, Ordering::SeqCst) + 1;
            serving.peak_open.fetch_max(open, Ordering::SeqCst);
            let serving = serving.clone();
            tokio::spawn(async move {
                serve(stream, id, serving.clone()).await;
                serving.open.fetch_sub(1, Ordering::SeqCst);
            });
        }
    });
    (address, seen)
}

async fn serve(mut stream: tokio::net::TcpStream, id: usize, seen: Arc<Seen>) {
    let mut buffer = Vec::new();
    let mut drop_next = false;
    loop {
        let Some((method, path)) = next_request(&mut stream, &mut buffer).await else {
            seen.closed.lock().unwrap().push(id);
            return;
        };
        seen.requests
            .lock()
            .unwrap()
            .push((id, method, path.clone()));
        if drop_next {
            seen.closed.lock().unwrap().push(id);
            return;
        }
        if path == "/big" || path == "/events" {
            let head: &[u8] = if path == "/big" {
                b"HTTP/1.1 200 OK\r\ncontent-length: 1000000\r\n\r\nxxxxxxxxxxxxxxxx"
            } else {
                b"HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ntransfer-encoding: chunked\r\n\r\n10\r\ndata: {\"n\": 1}\n\n\r\n"
            };
            let _ = stream.write_all(head).await;
            let mut rest = [0u8; 1024];
            while matches!(stream.read(&mut rest).await, Ok(n) if n > 0) {}
            seen.closed.lock().unwrap().push(id);
            return;
        }
        if path == "/slow" {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        drop_next = path == "/then-drop";
        let _ = stream
            .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\nok")
            .await;
    }
}

/// The next request's method and path, its body read and discarded; `None` once the other
/// end closed.
async fn next_request(
    stream: &mut tokio::net::TcpStream,
    buffer: &mut Vec<u8>,
) -> Option<(String, String)> {
    let head_end = loop {
        if let Some(at) = buffer.windows(4).position(|w| w == b"\r\n\r\n") {
            break at + 4;
        }
        if !fill(stream, buffer).await {
            return None;
        }
    };
    let head = String::from_utf8_lossy(&buffer[..head_end]).into_owned();
    let length: usize = head
        .lines()
        .filter_map(|line| line.split_once(':'))
        .find(|(name, _)| name.trim().eq_ignore_ascii_case("content-length"))
        .and_then(|(_, value)| value.trim().parse().ok())
        .unwrap_or(0);
    while buffer.len() < head_end + length {
        if !fill(stream, buffer).await {
            return None;
        }
    }
    buffer.drain(..head_end + length);
    let mut words = head.split_whitespace();
    let method = words.next().unwrap_or_default().to_owned();
    let path = words.next().unwrap_or_default().to_owned();
    Some((method, path))
}

/// Append what `stream` has next to `buffer`; false once the other end closed.
async fn fill(stream: &mut tokio::net::TcpStream, buffer: &mut Vec<u8>) -> bool {
    let mut chunk = [0u8; 4096];
    match stream.read(&mut chunk).await {
        Ok(0) | Err(_) => false,
        Ok(n) => {
            buffer.extend_from_slice(&chunk[..n]);
            true
        }
    }
}

/// The holder's host-call listener serving reads to `control`'s host for one read-only
/// grant, as [`handle`] does once a request's grant checks out.
async fn holder_listener(control: HostControl) -> String {
    let proxy = Arc::new(Proxy::new(String::new()));
    let (id, _) = proxy.grant_reader();
    let caller = Caller::Reader(id);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                continue;
            };
            let (control, proxy) = (control.clone(), proxy.clone());
            tokio::spawn(async move {
                let service = hyper::service::service_fn(move |request: Request<Incoming>| {
                    let (control, proxy) = (control.clone(), proxy.clone());
                    async move {
                        let (parts, body) = request.into_parts();
                        let path = parts.uri.path().to_owned();
                        let headers = passed_on(&parts.headers);
                        let method = parts.method.as_str().to_owned();
                        Ok::<_, std::convert::Infallible>(
                            read(&control, &proxy, caller, &method, &path, &headers, body).await,
                        )
                    }
                });
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(hyper_util::rt::TokioIo::new(stream), service)
                    .await;
            });
        }
    });
    address
}

/// A caller's connection to the holder and its answer to `GET path`, its body unread.
async fn get_through(
    holder: &str,
    path: &str,
) -> (Response<Incoming>, tokio::task::JoinHandle<()>) {
    let stream = tokio::net::TcpStream::connect(holder).await.unwrap();
    let (mut sender, connection) = hyper::client::conn::http1::handshake::<_, Full<Bytes>>(
        hyper_util::rt::TokioIo::new(stream),
    )
    .await
    .unwrap();
    let connection = tokio::spawn(async move {
        let _ = connection.await;
    });
    let request = Request::get(path)
        .header(header::HOST, holder)
        .body(Full::new(Bytes::new()))
        .unwrap();
    (sender.send_request(request).await.unwrap(), connection)
}

/// `GET path` through the holder, read to its end.
async fn read_through(holder: &str, path: &str) -> String {
    let (response, _connection) = get_through(holder, path).await;
    assert_eq!(response.status(), StatusCode::OK, "{path}");
    let body = response.into_body().collect().await.unwrap().to_bytes();
    String::from_utf8_lossy(&body).into_owned()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_hundred_reads_through_the_holder_share_a_handful_of_host_connections() {
    let (host, seen) = stand_in_host().await;
    let holder = holder_listener(HostControl::reaching(host)).await;
    for _ in 0..100 {
        assert_eq!(read_through(&holder, "/message").await, "ok");
    }
    let accepted = seen.accepted.load(Ordering::SeqCst);
    assert_eq!(seen.connection_of("/message").len(), 100);
    // One connection carries them all when each read waits for the one before it; two
    // allows for a kept connection that wasn't ready in time.
    assert!(accepted <= 2, "100 reads took {accepted} host connections");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_hundred_reads_at_once_wait_for_a_bounded_number_of_host_connections() {
    let bound = crate::holder::host_calls::READ_CONNECTIONS;
    let (host, seen) = stand_in_host().await;
    let holder = holder_listener(HostControl::reaching(host)).await;
    let reads: Vec<_> = (0..200)
        .map(|_| {
            let holder = holder.clone();
            tokio::spawn(async move { read_through(&holder, "/slow").await })
        })
        .collect();
    for read in reads {
        assert_eq!(read.await.unwrap(), "ok");
    }
    assert_eq!(seen.connection_of("/slow").len(), 200);
    let (accepted, peak) = (
        seen.accepted.load(Ordering::SeqCst),
        seen.peak_open.load(Ordering::SeqCst),
    );
    assert!(
        accepted <= bound && peak <= bound,
        "200 reads at once took {accepted} host connections, {peak} open at once; the bound is {bound}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn event_streams_through_the_holder_leave_room_for_other_reads() {
    let bound = crate::holder::host_calls::READ_CONNECTIONS;
    let (host, _seen) = stand_in_host().await;
    let holder = holder_listener(HostControl::reaching(host)).await;
    // As many streams as there are places for reads, each kept open by its caller.
    let mut streams = Vec::new();
    for _ in 0..bound {
        let (response, caller) = get_through(&holder, "/events").await;
        let mut body = response.into_body();
        assert!(body.frame().await.unwrap().is_ok());
        streams.push((body, caller));
    }
    let read = tokio::time::timeout(Duration::from_secs(2), read_through(&holder, "/read"));
    assert_eq!(
        read.await.expect("a read waited behind open event streams"),
        "ok"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_whose_caller_leaves_mid_answer_closes_its_host_connection() {
    let (host, seen) = stand_in_host().await;
    let holder = holder_listener(HostControl::reaching(host)).await;
    // A finished read leaves a kept connection, which the long read then takes.
    assert_eq!(read_through(&holder, "/first").await, "ok");
    let (response, caller) = get_through(&holder, "/big").await;
    let mut body = response.into_body();
    let frame = body.frame().await.unwrap().unwrap();
    assert_eq!(frame.data_ref().map(Bytes::len), Some(16));
    // The caller leaves with the answer half read: its connection to the holder closes.
    drop(body);
    caller.abort();
    let big = seen.connection_of("/big")[0];
    seen.wait_closed(big).await;
    assert_eq!(read_through(&holder, "/after").await, "ok");
    let after = seen.connection_of("/after")[0];
    assert_ne!(after, big, "a read went on the connection its caller left");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_on_a_kept_connection_the_host_closed_is_sent_once_more_on_a_new_one() {
    let (host, seen) = stand_in_host().await;
    let holder = holder_listener(HostControl::reaching(host)).await;
    assert_eq!(read_through(&holder, "/then-drop").await, "ok");
    assert_eq!(read_through(&holder, "/again").await, "ok");
    let first = seen.connection_of("/then-drop")[0];
    let again = seen.connection_of("/again");
    assert_eq!(
        again.len(),
        2,
        "sent once on the kept connection, once more"
    );
    assert_eq!(again[0], first);
    assert_ne!(again[1], first);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_mutation_gets_a_host_connection_of_its_own() {
    let (host, seen) = stand_in_host().await;
    let control = HostControl::reaching(host);
    let call = |method: &'static str, path: &'static str| {
        let control = control.clone();
        async move {
            let headers = [(
                header::CONTENT_TYPE,
                header::HeaderValue::from_static("application/json"),
            )];
            let body = if method == "GET" { "" } else { "{}" };
            let (response, connection) = control
                .open(method, path, &headers, Full::new(Bytes::from(body)))
                .await
                .unwrap();
            let answer = response.into_body().collect().await.unwrap().to_bytes();
            assert_eq!(&answer[..], b"ok");
            // Read to its end, as the proxy's answer body releases it.
            connection.release();
        }
    };
    call("GET", "/read").await;
    let kept = seen.connection_of("/read")[0];
    call("POST", "/mutate-1").await;
    call("POST", "/mutate-2").await;
    let first = seen.connection_of("/mutate-1")[0];
    let second = seen.connection_of("/mutate-2")[0];
    assert!(first != kept && second != kept && first != second);
    // A mutation's connection closes after it, even released; reads keep the read's.
    seen.wait_closed(first).await;
    seen.wait_closed(second).await;
    call("GET", "/read-again").await;
    assert_eq!(seen.connection_of("/read-again"), vec![kept]);
    assert_eq!(seen.accepted.load(Ordering::SeqCst), 3);
}
#[test]
fn only_live_forwarded_prompt_heads_carry_the_answered_marker() {
    use thalamus_harness_opencode::http::holder_headers::PROMPT_ANSWERED;
    let mut headers = header::HeaderMap::new();
    headers.insert(PROMPT_ANSWERED, header::HeaderValue::from_static("forged"));
    let forwarded = answer_head(
        StatusCode::INTERNAL_SERVER_ERROR,
        &headers,
        ProxyBody::full(vec![]),
        true,
    );
    assert_eq!(forwarded.headers()[PROMPT_ANSWERED], "true");
    let read = answer_head(StatusCode::OK, &headers, ProxyBody::full(vec![]), false);
    assert!(!read.headers().contains_key(PROMPT_ANSWERED));
    assert!(passed_on(&headers).is_empty());
    let failure = host_failure(CallError::Lost("no host response".into()));
    assert!(!failure.headers().contains_key(PROMPT_ANSWERED));
}
