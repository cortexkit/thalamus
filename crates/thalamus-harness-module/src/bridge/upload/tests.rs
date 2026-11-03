use super::*;
use std::future::{poll_fn, Future};

struct Refusal {
    name: String,
    token: String,
    path: String,
    method: &'static str,
    headers: String,
    status: u16,
}

fn refusals(bridge: &Bridge) -> Vec<Refusal> {
    let mut cases = Vec::new();
    let mut add = |name: &str, path: &str, method, headers: String, mode: &str, status| {
        let launch = bridge.launch().unwrap();
        {
            let mut l = launch.state.lock().unwrap();
            l.recorded = true;
            l.session = Some("session-1".into());
            match mode {
                "inactive" => l.active = false,
                "unrecorded" => l.recorded = false,
                _ => {}
            }
        }
        if mode == "poisoned" {
            let state = launch.state.clone();
            assert!(std::thread::spawn(move || {
                let _lock = state.lock().unwrap();
                panic!("poison launch for refusal coverage");
            })
            .join()
            .is_err());
        }
        cases.push(Refusal {
            name: name.into(),
            token: if mode == "bad-token" {
                "unknown".into()
            } else {
                launch.token
            },
            path: path.into(),
            method,
            headers,
            status,
        });
    };
    // These routes share authentication and JSON shape checks before collection.
    for path in [
        "/bridge/v2/admit",
        "/bridge/v2/hook",
        "/bridge/v2/observe",
        "/bridge/v2/notice",
        "/bridge/v2/native-tools/catalog",
        "/bridge/v2/events",
        "/bridge/v2/ack",
        "/bridge/v2/binding",
    ] {
        add(
            &format!("auth-{path}"),
            path,
            "POST",
            String::new(),
            "bad-token",
            401,
        );
        add(
            &format!("method-{path}"),
            path,
            "PUT",
            "Content-Type: application/json\r\n".into(),
            "",
            400,
        );
        add(
            &format!("type-{path}"),
            path,
            "POST",
            String::new(),
            "",
            400,
        );
    }
    add(
        "legacy-invalid-json",
        "/bridge/v2/admit",
        "POST",
        "Content-Type: application/json\r\n".into(),
        "",
        400,
    );
    cases
}

fn headers(case: &Refusal, length: usize) -> String {
    format!("{} {} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nAuthorization: Bearer {}\r\nX-Upload-Case: {}\r\nContent-Length: {length}\r\n{}\r\n", case.method, case.path, case.token, case.name, case.headers)
}

fn assert_reply(case: &Refusal, reply: &[u8]) {
    assert!(
        reply.starts_with(format!("HTTP/1.1 {} ", case.status).as_bytes()),
        "{}: {}",
        case.name,
        String::from_utf8_lossy(reply)
    );
    let split = reply.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
    let head = String::from_utf8_lossy(&reply[..split]).to_ascii_lowercase();
    let length: usize = head
        .lines()
        .find_map(|l| l.strip_prefix("content-length: "))
        .unwrap()
        .parse()
        .unwrap();
    assert_eq!(
        reply[split + 4..].len(),
        length,
        "{}: truncated response",
        case.name
    );
    serde_json::from_slice::<Value>(&reply[split + 4..]).unwrap();
}

async fn ordering_server(
    state: Arc<State>,
    polled: tokio::sync::mpsc::UnboundedSender<(String, bool)>,
) -> (std::net::SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        let mut connections = tokio::task::JoinSet::new();
        loop {
            tokio::select! {
                accepted = listener.accept() => {
                    let (socket, _) = accepted.unwrap();
                    let state = state.clone();
                    let polled = polled.clone();
                    connections.spawn(async move {
                        hyper::server::conn::http1::Builder::new()
                            .keep_alive(false)
                            .serve_connection(TokioIo::new(socket), service_fn(move |request| {
                                let name = request.headers()["X-Upload-Case"].to_str().unwrap().to_owned();
                                let polled = polled.clone();
                                let mut reply = Box::pin(exchange(state.clone(), request));
                                let mut reported = false;
                                async move {
                                    poll_fn(move |cx| {
                                        let result = reply.as_mut().poll(cx);
                                        if !reported {
                                            polled.send((name.clone(), result.is_pending())).unwrap();
                                            reported = true;
                                        }
                                        result
                                    }).await
                                }
                            }))
                            .await
                            .unwrap();
                    });
                }
                Some(result) = connections.join_next(), if !connections.is_empty() => { result.unwrap(); }
            }
        }
    });
    (address, task)
}

#[tokio::test(start_paused = true)]
async fn refusals_read_upload_before_response() {
    let bridge = Bridge::start(Arc::new(Health::default())).unwrap();
    let cases = refusals(&bridge);
    let count = cases.len();
    let (polled, mut observations) = tokio::sync::mpsc::unbounded_channel();
    let (address, server) = ordering_server(bridge.state.clone(), polled).await;
    // Every refusal must read or drain the body before sending its response. The
    // server's first poll of exchange must be Pending while clients withhold the body.
    // Freeze the upload budget while sockets send headers and clients wait at the barrier.
    let clock = tokio::spawn(async {
        loop {
            tokio::task::yield_now().await;
        }
    });
    let release = Arc::new(tokio::sync::Semaphore::new(0));
    let mut clients = tokio::task::JoinSet::new();
    for case in cases {
        let release = release.clone();
        clients.spawn(async move {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            let body = vec![0xff; 128 * 1024];
            let mut socket = tokio::net::TcpStream::connect(address).await.unwrap();
            socket
                .write_all(headers(&case, body.len()).as_bytes())
                .await
                .unwrap();
            release.acquire().await.unwrap().forget();
            socket.write_all(&body).await.unwrap();
            let mut reply = Vec::new();
            socket
                .read_to_end(&mut reply)
                .await
                .expect("refusal must not reset the connection");
            assert_reply(&case, &reply);
        });
    }
    for _ in 0..count {
        let (name, pending) = observations.recv().await.unwrap();
        assert!(
            pending,
            "early refusal was sent before upload completed: {name}"
        );
    }
    release.add_permits(count);
    let mut failures = Vec::new();
    while let Some(result) = clients.join_next().await {
        if let Err(error) = result {
            failures.push(error);
        }
    }
    clock.abort();
    server.abort();
    assert!(
        failures.is_empty(),
        "refused upload clients failed: {failures:?}"
    );
    eprintln!("checked {count} concurrent refusal uploads after observing Pending responses");
}
