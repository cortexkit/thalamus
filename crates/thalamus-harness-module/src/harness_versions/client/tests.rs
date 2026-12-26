use std::{fs, future::Future, io, net::SocketAddr, sync::Mutex};

use futures_util::FutureExt;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

use super::*;
use crate::harness_versions::{
    high_water::{CACHE_FILE, HIGH_WATER_FILE},
    list_tests::{
        active, boot, data_dir, envelope, expired, files, now, product_seq, trust, BUNDLE,
        BUNDLE_DIGEST,
    },
    Harness,
};

struct Peer(TcpListener);

impl Peer {
    async fn new() -> Self {
        Self(TcpListener::bind("127.0.0.1:0").await.unwrap())
    }

    fn address(&self) -> SocketAddr {
        self.0.local_addr().unwrap()
    }

    fn endpoint(&self) -> ListEndpoint {
        ListEndpoint::parse(&format!("http://{}/versions?channel=test", self.address())).unwrap()
    }

    async fn request(&self) -> (String, TcpStream) {
        let (mut socket, _) = bounded(self.0.accept()).await.unwrap();
        let mut bytes = Vec::new();
        while !bytes.ends_with(b"\r\n\r\n") {
            let byte = bounded(socket.read_u8()).await.unwrap();
            bytes.push(byte);
            assert!(bytes.len() < 4096, "GET headers must fit within 4 KiB");
        }
        (String::from_utf8(bytes).unwrap(), socket)
    }

    fn assert_no_connection(&self) {
        assert!(
            self.0.accept().now_or_never().is_none(),
            "unexpected connection to {}",
            self.address()
        );
    }
}

// Poll readiness without letting Tokio's paused clock jump implicitly to the next timer.
async fn bounded<F: Future>(future: F) -> F::Output {
    let until = std::time::Instant::now() + Duration::from_secs(5);
    tokio::pin!(future);
    loop {
        tokio::select! {
            biased;
            result = &mut future => return result,
            _ = task::yield_now() => assert!(std::time::Instant::now() < until, "no socket or worker progress within five seconds"),
        }
    }
}

async fn reply(mut socket: TcpStream, status: &str, headers: &str, body: &[u8]) {
    socket
        .write_all(
            format!(
                "HTTP/1.1 {status}\r\nContent-Length: {}\r\n{headers}\r\n",
                body.len()
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    socket.write_all(body).await.unwrap();
}

fn assert_get(request: &str, held_seq: Option<u64>) {
    assert!(
        request.starts_with("GET /versions?channel=test HTTP/1.1\r\n"),
        "{request}"
    );
    let headers: Vec<_> = request
        .lines()
        .skip(1)
        .filter_map(|line| line.split_once(": "))
        .collect();
    let header = |name| {
        headers
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| *value)
    };
    assert_eq!(
        header("user-agent"),
        Some(concat!("ck-thalamus-harness/", env!("CARGO_PKG_VERSION")))
    );
    assert_eq!(
        header("if-none-match"),
        held_seq.map(|seq| format!("\"hv-{seq}\"")).as_deref()
    );
}

async fn round_trip(
    client: &ListClient,
    peer: &Peer,
    server: impl Future<Output = ()>,
) -> Result<(), String> {
    let transport = Transport::new(peer.endpoint()).unwrap();
    let (_send_stop, mut stop) = oneshot::channel();
    let (result, ()) = tokio::join!(refresh_once(&client.shared, &transport, &mut stop), server);
    result.unwrap().1
}

fn local_client(state: ListState, trust: Trust) -> ListClient {
    let trust = Arc::new(trust);
    ListClient::new(state, move || (Some(trust.clone()), now()))
}

fn label(client: &ListClient) -> String {
    client.read(|list, trust, _| {
        list.label(Harness::ClaudeCode, "2.1.10", trust)
            .as_str()
            .into()
    })
}

#[test]
fn endpoints_require_literal_loopback_with_http_or_https() {
    for url in [
        "http://127.0.0.1/versions",
        "https://127.0.0.1:443",
        "http://[::1]:8080/versions",
        "https://[::1]/versions",
    ] {
        assert!(ListEndpoint::parse(url).is_ok(), "{url}");
    }
    for url in [
        "https://models.cortexkit.io/v1/harness-versions",
        "http://localhost/",
        "http://127.0.0.2/",
        "http://127.1/",
        "http://[0:0:0:0:0:0:0:1]/",
        "http://[::ffff:127.0.0.1]/",
        "http://127.0.0.1.example.org/",
        "http://127.0.0.1@example.org/",
        "http://example.org@127.0.0.1/",
        "http://127.0.0.1:0/",
        "http://127.0.0.1:65536/",
        "http://127.0.0.1:/",
        "http://127.0.0.1/#foo",
        "/relative",
        "file://127.0.0.1/foo",
    ] {
        assert!(!ListEndpoint::parse(url).unwrap_err().is_empty(), "{url}");
    }
}

#[tokio::test]
async fn not_modified_rechecks_latest_freshness_and_key_state_without_writes() {
    let dir = data_dir();
    let key = Arc::new(active());
    let context = Arc::new(Mutex::new((key.clone(), now())));
    let snapshot = context.clone();
    let client = ListClient::new(boot(dir.path(), &key), move || {
        let (trust, time) = &*snapshot.lock().unwrap();
        (Some(trust.clone()), *time)
    });
    let before = files(dir.path());
    let peer = Peer::new().await;
    for (key, time, reason, expected) in [
        (key.clone(), now(), None, "verified"),
        (key.clone(), expired(), None, "verified"),
        (
            Arc::new(trust("harness-versions", "retired", None)),
            now(),
            Some("no cutoff sequence"),
            "not_verified_yet",
        ),
        (
            Arc::new(trust(
                "harness-versions",
                "compromised",
                Some((1, BUNDLE_DIGEST)),
            )),
            now(),
            None,
            "verified",
        ),
    ] {
        let result = round_trip(&client, &peer, async {
            let (request, socket) = peer.request().await;
            assert_get(&request, Some(1));
            *context.lock().unwrap() = (key.clone(), time);
            reply(socket, "304 Not Modified", "", b"").await;
        })
        .await;
        match reason {
            Some(reason) => assert!(result.unwrap_err().contains(reason)),
            None => result.unwrap(),
        }
        let reread = ListState::open(dir.path(), Some(&key), time, None);
        let reread_label = reread.label(Harness::ClaudeCode, "2.1.10", Some(&key));
        assert_eq!(reread_label.as_str(), expected);
        assert_eq!(label(&client), expected);
        assert_eq!(files(dir.path()), before);
    }
}

#[tokio::test]
async fn recovery_fetches_unconditionally_and_only_accepts_the_floor_digest() {
    let dir = data_dir();
    let trust = active();
    let mut list = boot(dir.path(), &trust);
    let seq_two = product_seq("2");
    let newest = envelope(&seq_two);
    assert_eq!(list.accept(&newest, Some(&trust), now()).unwrap(), 2);
    drop(list);
    fs::write(dir.path().join(CACHE_FILE), BUNDLE).unwrap();
    let before = files(dir.path());
    let client = local_client(boot(dir.path(), &trust), trust);
    let peer = Peer::new().await;
    assert_eq!(label(&client), "not_verified_yet");

    let conflict = envelope(&format!("{seq_two}\n"));
    for (status, body, reason) in [
        (
            "304 Not Modified",
            &[][..],
            "does not match a held verified list",
        ),
        ("200 OK", BUNDLE, "below high-water 2"),
        ("200 OK", &conflict, "conflicts with the high-water digest"),
    ] {
        let result = round_trip(&client, &peer, async {
            let (request, socket) = peer.request().await;
            assert_get(&request, None);
            reply(socket, status, "", body).await;
        })
        .await;
        assert!(result.unwrap_err().contains(reason));
        assert_eq!(files(dir.path()), before);
        assert_eq!(label(&client), "not_verified_yet");
    }

    round_trip(&client, &peer, async {
        let (request, socket) = peer.request().await;
        assert_get(&request, None);
        reply(
            socket,
            "200 OK",
            "ETag: \"unrelated-server-value\"\r\nCache-Control: max-age=86400\r\n",
            &newest,
        )
        .await;
    })
    .await
    .unwrap();
    assert_eq!(files(dir.path()), (before.0, newest));
    assert_eq!(label(&client), "verified");
    round_trip(&client, &peer, async {
        let (request, socket) = peer.request().await;
        assert_get(&request, Some(2));
        reply(socket, "304 Not Modified", "", b"").await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn oversized_response_is_refused_before_it_is_read_to_its_end() {
    let peer = Peer::new().await;
    let transport = Transport::new(peer.endpoint()).unwrap();
    let limit = crate::harness_versions::envelope::MAX_ENVELOPE_BYTES;
    let (answer, ()) = tokio::join!(transport.fetch(None), async {
        let (_, mut socket) = peer.request().await;
        let headers = "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n";
        socket.write_all(headers.as_bytes()).await.unwrap();
        // The body never ends, so only the limit can finish the read. The client closes
        // the connection there, which can fail the last writes.
        let chunk = vec![b' '; 64 * 1024];
        for _ in 0..=limit / chunk.len() {
            let _ = socket.write_all(b"10000\r\n").await;
            let _ = socket.write_all(&chunk).await;
            let _ = socket.write_all(b"\r\n").await;
        }
    });
    let why = answer.unwrap_err();
    assert!(why.contains("length limit exceeded"), "{why}");
}

#[tokio::test]
async fn damaged_high_water_refuses_the_valid_response() {
    let dir = data_dir();
    let trust = active();
    let client = local_client(boot(dir.path(), &trust), trust);
    fs::write(dir.path().join(HIGH_WATER_FILE), b"damaged").unwrap();
    let before = files(dir.path());
    let peer = Peer::new().await;
    let result = round_trip(&client, &peer, async {
        let (request, socket) = peer.request().await;
        assert_get(&request, None);
        reply(socket, "200 OK", "", &envelope(&product_seq("2"))).await;
    })
    .await;
    assert!(result.unwrap_err().contains("high-water is damaged"));
    assert_eq!(files(dir.path()), before);
    assert_eq!(label(&client), "not_verified_yet");
}

#[tokio::test(start_paused = true)]
async fn refresh_is_opt_in_deadline_bounded_and_does_not_block_local_reads() {
    let dir = data_dir();
    let trust = active();
    let state = ListState::open(dir.path(), Some(&trust), now(), None);
    let mut client = local_client(state, trust);
    let peer = Peer::new().await;
    time::advance(Duration::from_secs(2 * 3600)).await;
    peer.assert_no_connection();
    assert!(!dir.path().join(CACHE_FILE).exists());

    client.start(peer.endpoint()).unwrap();
    assert!(client
        .start(peer.endpoint())
        .unwrap_err()
        .contains("already running"));
    let (request, mut first) = peer.request().await;
    let started = time::Instant::now();
    assert_get(&request, None);
    time::advance(Duration::from_secs(50)).await;
    first
        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n{")
        .await
        .unwrap();
    time::advance(Duration::from_secs(9)).await;
    assert!(
        matches!(first.try_read(&mut [0]), Err(err) if err.kind() == io::ErrorKind::WouldBlock)
    );
    peer.assert_no_connection();
    assert_eq!(label(&client), "not_verified_yet");

    time::advance(Duration::from_millis(1010)).await;
    assert_eq!(
        bounded(first.read(&mut [0])).await.unwrap(),
        0,
        "stalled socket should close"
    );
    assert!(!dir.path().join(CACHE_FILE).exists());
    // The attempt failed, so the next one doesn't wait for the hourly one. It took as long as
    // the first retry waits, so that one is due now.
    assert!(time::Instant::now() >= started + FIRST_RETRY);
    let (request, second) = peer.request().await;
    assert_get(&request, None);
    reply(second, "200 OK", "", BUNDLE).await;
    bounded(async {
        while label(&client) != "verified" {
            task::yield_now().await;
        }
    })
    .await;
    assert_eq!(fs::read(dir.path().join(CACHE_FILE)).unwrap(), BUNDLE);
    client.shutdown().await.unwrap();
    time::advance(Duration::from_secs(2 * 3600)).await;
    peer.assert_no_connection();
}

#[tokio::test(start_paused = true)]
async fn periodic_deadline_is_between_54_and_66_minutes_from_attempt_start() {
    let started = time::Instant::now();
    // Even if post-response storage has taken a long time, the deadline uses the attempt start.
    time::advance(Duration::from_secs(2 * 3600)).await;
    let hourly = Duration::from_secs(54 * 60)..=Duration::from_secs(66 * 60);
    let delay = |failures| next_deadline(started, failures) - started;
    assert!(
        hourly.contains(&delay(0)),
        "expected a 54–66 minute start-to-start interval, got {:?}",
        delay(0)
    );
    // Without a network the first tries are close together, and never less than hourly.
    let minutes: Vec<_> = (1..=6).map(|failed| delay(failed).as_secs() / 60).collect();
    assert_eq!(minutes, [1, 2, 4, 8, 16, 32]);
    for failures in [7, 40, u32::MAX] {
        assert!(hourly.contains(&delay(failures)), "{failures}");
    }
}

#[test]
fn redirects_are_refused_without_connecting_to_a_target_or_environment_proxy() {
    const CHILD: &str = "THALAMUS_TEST_LIST_PROXY_CHILD";
    if std::env::var_os(CHILD).is_some() {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(check_redirect_refusals());
        return;
    }

    // Child-only variables keep the proxy isolated from other tests in this process.
    let proxy = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    proxy.set_nonblocking(true).unwrap();
    let proxy_url = format!("http://{}", proxy.local_addr().unwrap());
    let test = concat!(
        "harness_versions::client::tests::",
        "redirects_are_refused_without_connecting_to_a_target_or_environment_proxy"
    );
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", test])
        .env(CHILD, "1")
        .env("http_proxy", &proxy_url)
        .env("HTTP_PROXY", &proxy_url)
        .env("https_proxy", &proxy_url)
        .env("HTTPS_PROXY", &proxy_url)
        .env("all_proxy", &proxy_url)
        .env("ALL_PROXY", &proxy_url)
        .env_remove("no_proxy")
        .env_remove("NO_PROXY")
        .output()
        .unwrap();
    assert!(
        matches!(proxy.accept(), Err(err) if err.kind() == io::ErrorKind::WouldBlock),
        "a request reached the proxy"
    );
    assert!(
        output.status.success() && String::from_utf8_lossy(&output.stdout).contains("1 passed"),
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[tokio::test]
async fn https_starts_with_tls_and_does_not_fall_back_to_http() {
    let peer = Peer::new().await;
    let endpoint = ListEndpoint::parse(&format!("https://{}/versions", peer.address())).unwrap();
    let transport = Transport::new(endpoint).unwrap();
    let (result, ()) = bounded(async {
        tokio::join!(transport.fetch(None), async {
            let (mut socket, _) = peer.0.accept().await.unwrap();
            let mut hello = [0; 5];
            socket.read_exact(&mut hello).await.unwrap();
            assert_eq!(
                hello[0], 22,
                "expected a TLS handshake record, not an HTTP request"
            );
            socket
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
                .await
                .unwrap();
        })
    })
    .await;
    assert!(result.unwrap_err().contains("list request failed"));
    peer.assert_no_connection();
}

async fn check_redirect_refusals() {
    let dir = data_dir();
    let trust = active();
    let client = local_client(boot(dir.path(), &trust), trust);
    let before = files(dir.path());
    let original = Peer::new().await;
    let target = Peer::new().await;
    for location in [
        format!("http://{}/redirected", target.address()),
        format!("http://localhost:{}/redirected", target.address().port()),
    ] {
        let result = bounded(round_trip(&client, &original, async {
            let (request, socket) = original.request().await;
            assert_get(&request, Some(1));
            reply(
                socket,
                "307 Temporary Redirect",
                &format!("Location: {location}\r\n"),
                b"",
            )
            .await;
        }))
        .await;
        assert!(result.unwrap_err().contains("redirected: 307"));
        assert_eq!(files(dir.path()), before);
        original.assert_no_connection();
        target.assert_no_connection();
    }
}

/// Somebody who waits for an install doesn't wait for the next hourly attempt, and doesn't wait
/// long for a server that says nothing.
#[tokio::test(start_paused = true)]
async fn a_wanted_list_is_fetched_at_once_and_waited_for_only_so_long() {
    let dir = data_dir();
    let trust = active();
    let state = ListState::open(dir.path(), Some(&trust), now(), None);
    let mut client = local_client(state, trust);
    let wait = Duration::from_secs(20);
    // One that never fetches has nothing to wait for.
    client.fetch_now(wait).await;
    let peer = Peer::new().await;
    client.start(peer.endpoint()).unwrap();
    let (_, socket) = peer.request().await;
    reply(socket, "503 Service Unavailable", "", b"").await;
    bounded(async {
        while *client.shared.attempts.borrow() == 0 {
            task::yield_now().await;
        }
    })
    .await;
    peer.assert_no_connection();

    let begun = time::Instant::now();
    let ((), ()) = tokio::join!(bounded(client.fetch_now(wait)), async {
        let (_, socket) = peer.request().await;
        reply(socket, "200 OK", "", BUNDLE).await;
    });
    assert_eq!(time::Instant::now(), begun);
    assert_eq!(label(&client), "verified");

    let ((), _silent) = tokio::join!(client.fetch_now(wait), async {
        let silent = peer.request().await;
        time::advance(wait).await;
        silent
    });
    client.shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn shutdown_cancels_the_active_request_and_joins_the_worker() {
    let dir = data_dir();
    let trust = active();
    let mut client = local_client(boot(dir.path(), &trust), trust);
    let before = files(dir.path());
    let peer = Peer::new().await;
    client.start(peer.endpoint()).unwrap();
    let (request, mut socket) = peer.request().await;
    assert_get(&request, Some(1));
    bounded(client.shutdown()).await.unwrap();
    assert_eq!(bounded(socket.read(&mut [0])).await.unwrap(), 0);
    assert_eq!(files(dir.path()), before);
    time::advance(Duration::from_secs(2 * 3600)).await;
    peer.assert_no_connection();
}

#[test]
fn the_list_comes_through_the_computers_proxy() {
    use crate::upstream_tls::proxy_tests::{in_a_process_of_its_own, Answers, Certificate, Proxy};
    let name = "harness_versions::client::tests::the_list_comes_through_the_computers_proxy";
    let folder = tempfile::tempdir().unwrap();
    let certificate = Certificate::new(folder.path(), &["models.cortexkit.io"]);
    let proxy = Proxy::start(Answers::Connects, certificate.server("a list"));
    let url = proxy.url();
    if in_a_process_of_its_own(name, &[("HTTPS_PROXY", &*url), certificate.trusted()]) {
        assert_eq!(proxy.asked(), ["models.cortexkit.io:443"]);
        return;
    }
    let mut runtime = tokio::runtime::Builder::new_current_thread();
    let reply = runtime.enable_all().build().unwrap().block_on(async {
        let transport = Transport::new(ListEndpoint::public()).unwrap();
        transport.fetch(None).await.unwrap()
    });
    assert!(matches!(reply, Reply::Envelope(body) if body == "a list"));
}

/// A computer whose disk failed for a moment at the start gets its last list back at the next
/// refresh, also without a network.
#[tokio::test]
async fn a_list_that_couldnt_be_read_at_the_start_is_read_at_the_next_refresh() {
    let dir = data_dir();
    let trust = active();
    drop(boot(dir.path(), &trust));
    let mut state = ListState::open(dir.path(), Some(&trust), now(), None);
    state.forget_as_unread();
    let client = local_client(state, trust);
    assert_eq!(label(&client), "not_verified_yet");
    client.shared.read_unread();
    assert_eq!(label(&client), "verified");
}
