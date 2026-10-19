// Fake-upstream tests for a turn whose working-directory directive names a root the
// gateway cannot canonicalize. Such a turn is a real conversation turn, not a title
// request, so a gateway that manages context must refuse it with the retryable 503
// before anything reaches the provider. A refusal is proved by the upstream's request
// count staying zero and the transform never being called.
//
// The roots come from `crate::identity::test_roots`: in this crate's test build the
// shared canonicalizer stalls past its deadline on one prefix and fails at once on the
// other. Each request uses its own root so no two share an in-flight resolution.
use super::*;
use crate::identity::test_roots;
use std::sync::atomic::AtomicUsize;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const TOKEN: &str = "fixture-instance";

/// Counts the transform's calls; a refused turn must leave it at zero.
struct CountCalls(Arc<AtomicUsize>);

#[async_trait::async_trait]
impl crate::Transform for CountCalls {
    async fn apply(&self, input: &crate::TransformInput) -> crate::TransformResult {
        self.0.fetch_add(1, Ordering::SeqCst);
        crate::IdentityTransform.apply(input).await
    }
}

/// An upstream that answers 200 to every request and records each one.
async fn counting_upstream() -> (u16, tokio::task::JoinHandle<()>, UpstreamRequests) {
    mock_upstream(true, |_req: Request<Full<Bytes>>| async {
        Ok::<_, Infallible>(
            Response::builder()
                .status(200)
                .body(Full::new(Bytes::from_static(br#"{"ok":true}"#)))
                .unwrap(),
        )
    })
    .await
}

/// A gateway with a transform installed, plus the handles a test reads afterwards.
struct Managed {
    proxy_port: u16,
    proxy_task: tokio::task::JoinHandle<()>,
    upstream_task: tokio::task::JoinHandle<()>,
    upstream: UpstreamRequests,
    calls: Arc<AtomicUsize>,
    pipeline: Arc<crate::TransformPipeline>,
}

impl Managed {
    async fn start() -> Self {
        let (upstream_port, upstream_task, upstream) = counting_upstream().await;
        let calls = Arc::new(AtomicUsize::new(0));
        let pipeline = Arc::new(crate::TransformPipeline::new(Box::new(CountCalls(
            Arc::clone(&calls),
        ))));
        let state = test_proxy_state(upstream_port);
        *state.pipeline.write().unwrap() = Some(Arc::clone(&pipeline));
        let (proxy_task, proxy_port) = spawn_proxy(state).await;
        Self {
            proxy_port,
            proxy_task,
            upstream_task,
            upstream,
            calls,
            pipeline,
        }
    }

    async fn stop(self) {
        self.proxy_task.abort();
        self.upstream_task.abort();
        let _ = self.proxy_task.await;
        let _ = self.upstream_task.await;
    }
}

/// A two-message conversation turn whose system prompt names `root` as its directive.
fn turn_in(root: &str) -> Vec<u8> {
    serde_json::to_vec(&serde_json::json!({
        "model": "m",
        "system": [{"type": "text", "text": format!("Primary working directory: {root}")}],
        "messages": [
            {"role": "user", "content": "first"},
            {"role": "assistant", "content": "reply"},
            {"role": "user", "content": "second"},
        ],
    }))
    .unwrap()
}

/// Send one Messages API request and return the whole raw response.
async fn send(proxy_port: u16, session: &str, token: Option<&str>, body: &[u8]) -> String {
    let mut socket = TcpStream::connect(("127.0.0.1", proxy_port)).await.unwrap();
    let token_header = token
        .map(|token| format!("{INSTANCE_TOKEN_HEADER}: {token}\r\n"))
        .unwrap_or_default();
    socket
        .write_all(
            format!(
                "POST /v1/messages HTTP/1.1\r\nHost: localhost\r\n\
                 X-Claude-Code-Session-Id: {session}\r\n{token_header}\
                 Content-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    socket.write_all(body).await.unwrap();
    let mut response = Vec::new();
    // The stalled resolver gives up at the canonicalizer's two-second deadline; anything
    // far past it means the request hung instead of being refused.
    tokio::time::timeout(Duration::from_secs(15), socket.read_to_end(&mut response))
        .await
        .expect("the gateway answered")
        .unwrap();
    String::from_utf8_lossy(&response).into_owned()
}

/// Every turn under `prefix`, with and without a launch token, is refused with the
/// retryable 503 naming `reason`, and none reaches the transform or the provider.
async fn assert_refused_with_and_without_a_token(prefix: &str, reason: &str) {
    let gateway = Managed::start().await;
    for (case, token) in [("untokened", None), ("tokened", Some(TOKEN))] {
        let root = format!("{prefix}{case}");
        let response = send(gateway.proxy_port, case, token, &turn_in(&root)).await;
        assert!(
            response.starts_with("HTTP/1.1 503"),
            "{case} turn under an unresolved root must be refused: {response}"
        );
        assert!(
            response.contains(&format!("project root unresolved: {reason}")),
            "{case} refusal must name why the root is unresolved: {response}"
        );
        assert_eq!(
            gateway.pipeline.stats().last_unavailable_reason().as_deref(),
            Some(format!("project root unresolved: {reason}").as_str()),
            "{case} refusal must be counted on the transform's status surface"
        );
    }
    assert_eq!(gateway.upstream.lock().unwrap().len(), 0, "no turn reached the provider");
    assert_eq!(gateway.calls.load(Ordering::SeqCst), 0, "no turn reached the transform");
    assert_eq!(gateway.pipeline.stats().turns_observed(), 2);
    gateway.stop().await;
}

/// A filesystem that does not answer before the deadline must not turn a conversation
/// into an unmanaged one: the turn is refused, and the client's retry finds the cache
/// filled once the resolution finishes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stalled_root_refuses_the_turn_with_and_without_a_token() {
    assert_refused_with_and_without_a_token(test_roots::STALLS, "stalled").await;
}

/// A root with no canonical form (a permission error, a symlink loop) is refused the
/// same way, never forwarded as if the request carried no directive.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unresolvable_root_refuses_the_turn_with_and_without_a_token() {
    assert_refused_with_and_without_a_token(test_roots::UNRESOLVABLE, "unresolvable").await;
}

/// A gateway configured to manage context with nothing installed refuses an unresolved
/// turn too. Its own "not installed" guard counts only turns with a directive, so an
/// unresolved root read as "no directive" would slip past it and forward raw.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unresolved_root_is_refused_on_a_configured_gateway_with_nothing_installed() {
    let (upstream_port, upstream_task, upstream) = counting_upstream().await;
    let mut state = test_proxy_state(upstream_port);
    state.transform_required = true;
    let (proxy_task, proxy_port) = spawn_proxy(state).await;
    let root = format!("{}nothing-installed", test_roots::UNRESOLVABLE);
    let response = send(proxy_port, "nothing-installed", None, &turn_in(&root)).await;
    assert!(response.starts_with("HTTP/1.1 503"), "{response}");
    assert!(
        response.contains("project root unresolved: unresolvable"),
        "{response}"
    );
    assert_eq!(upstream.lock().unwrap().len(), 0);
    proxy_task.abort();
    upstream_task.abort();
    let _ = proxy_task.await;
    let _ = upstream_task.await;
}

/// A title request carries no directive at all. It is not a conversation turn and keeps
/// forwarding as it came, on a managing gateway, with or without a launch token.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_title_request_without_a_directive_still_forwards() {
    let gateway = Managed::start().await;
    let title =
        br#"{"model":"m","system":"Generate a title.","messages":[{"role":"user","content":"title"}]}"#;
    for (case, token) in [("title-untokened", None), ("title-tokened", Some(TOKEN))] {
        let response = send(gateway.proxy_port, case, token, title).await;
        assert!(response.starts_with("HTTP/1.1 200"), "{case}: {response}");
    }
    let bodies: Vec<Vec<u8>> = gateway
        .upstream
        .lock()
        .unwrap()
        .iter()
        .map(|request| request.body().to_vec())
        .collect();
    assert_eq!(
        bodies,
        vec![title.to_vec(), title.to_vec()],
        "both title requests reached the provider unchanged"
    );
    assert_eq!(gateway.calls.load(Ordering::SeqCst), 0);
    gateway.stop().await;
}

/// Claude Code's own summary request under an unresolved root stays refused: it is a
/// managed conversation's summary whatever its root, and sends nothing upstream.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_summary_request_under_an_unresolved_root_stays_refused() {
    let gateway = Managed::start().await;
    let root = format!("{}summary", test_roots::UNRESOLVABLE);
    let summary = serde_json::to_vec(&serde_json::json!({
        "model": "m",
        "system": [{"type": "text", "text": format!("Primary working directory: {root}")}],
        "messages": [
            {"role": "user", "content": "earlier"},
            {"role": "user", "content": "CRITICAL: Respond with TEXT ONLY. Do NOT call any tools.\n\nsummarise\n\nREMINDER: Do NOT call any tools."},
        ],
    }))
    .unwrap();
    let response = send(gateway.proxy_port, "summary", None, &summary).await;
    assert!(response.starts_with("HTTP/1.1 503"), "{response}");
    assert_eq!(gateway.upstream.lock().unwrap().len(), 0);
    assert_eq!(gateway.calls.load(Ordering::SeqCst), 0);
    gateway.stop().await;
}

/// A gateway that manages no context forwards every untokened turn raw, a resolved
/// root's included, so refusing an unresolved one there would protect nothing. It keeps
/// forwarding; a launch-token turn is still refused, as it is for a missing directive.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_plain_forwarder_refuses_only_the_launched_turn_under_an_unresolved_root() {
    let (upstream_port, upstream_task, upstream) = counting_upstream().await;
    let (proxy_task, proxy_port) = spawn_proxy(test_proxy_state(upstream_port)).await;
    let untokened = turn_in(&format!("{}plain-untokened", test_roots::UNRESOLVABLE));
    let response = send(proxy_port, "plain-untokened", None, &untokened).await;
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    let tokened = turn_in(&format!("{}plain-tokened", test_roots::UNRESOLVABLE));
    let response = send(proxy_port, "plain-tokened", Some(TOKEN), &tokened).await;
    assert!(response.starts_with("HTTP/1.1 503"), "{response}");
    assert!(
        response.contains("project root unresolved: unresolvable"),
        "{response}"
    );
    let upstream_bodies: Vec<Vec<u8>> = upstream
        .lock()
        .unwrap()
        .iter()
        .map(|request| request.body().to_vec())
        .collect();
    assert_eq!(upstream_bodies, vec![untokened]);
    proxy_task.abort();
    upstream_task.abort();
    let _ = proxy_task.await;
    let _ = upstream_task.await;
}
