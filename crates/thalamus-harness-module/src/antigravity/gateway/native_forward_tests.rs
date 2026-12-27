use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use flate2::write::GzEncoder;
use http_body_util::BodyExt;
use hyper::header::HeaderValue;
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use super::*;
use crate::antigravity::gateway::{Account, ForwardCall};

const AGENT: &str =
    "antigravity/cli/1.5.23 (aidev_client; os_type=darwin; arch=arm64; cl=1035033525; auth_method=consumer)";
const ROUTE: &str = "gemini-4-neon-low";

/// One request as the upstream read it.
#[derive(Debug)]
struct Seen {
    line: String,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

struct Answer {
    status: u16,
    content_type: &'static str,
    body: Vec<u8>,
}

fn gzip(bytes: &[u8]) -> Vec<u8> {
    let mut encoder = GzEncoder::new(Vec::new(), flate2::Compression::default());
    encoder.write_all(bytes).unwrap();
    encoder.finish().unwrap()
}

fn models(enum_for_route: &str) -> Answer {
    Answer {
        status: 200,
        content_type: "application/json",
        body: json!({"models": {ROUTE: {"model": enum_for_route}, "gemini-4-neon-high": {"model": "MODEL_PLACEHOLDER_M535"}}})
            .to_string()
            .into_bytes(),
    }
}

const EVENTS: &str = "data: {\"response\":{\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"Hi\"}]}}]}}\n\ndata: {\"response\":{\"candidates\":[{\"finishReason\":\"STOP\"}]}}\n\n";

fn stream() -> Answer {
    Answer {
        status: 200,
        content_type: "text/event-stream",
        body: EVENTS.as_bytes().to_vec(),
    }
}

fn refused(status: u16) -> Answer {
    Answer {
        status,
        content_type: "application/json",
        body: json!({"error": {"code": status, "status": "PERMISSION_DENIED", "message": "no"}})
            .to_string()
            .into_bytes(),
    }
}

/// A loopback upstream that answers each request with the next answer, gzip-encoded, and
/// keeps what it read.
async fn upstream(answers: Vec<Answer>) -> (SocketAddr, Arc<Mutex<Vec<Seen>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let answers = Arc::new(Mutex::new(answers.into_iter()));
    let kept = seen.clone();
    tokio::spawn(async move {
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            let seen = kept.clone();
            let answers = answers.clone();
            tokio::spawn(async move {
                let mut buffer = Vec::new();
                loop {
                    let end = loop {
                        if let Some(end) = buffer.windows(4).position(|w| w == b"\r\n\r\n") {
                            break end;
                        }
                        let mut chunk = [0u8; 4096];
                        let read = socket.read(&mut chunk).await.unwrap_or(0);
                        if read == 0 {
                            return;
                        }
                        buffer.extend_from_slice(&chunk[..read]);
                    };
                    let head = String::from_utf8(buffer[..end].to_vec()).unwrap();
                    let mut lines = head.split("\r\n");
                    let line = lines.next().unwrap().to_owned();
                    let headers: Vec<(String, String)> = lines
                        .map(|line| {
                            let (name, value) = line.split_once(": ").unwrap();
                            (name.to_owned(), value.to_owned())
                        })
                        .collect();
                    let length: usize = headers
                        .iter()
                        .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
                        .map_or(0, |(_, value)| value.parse().unwrap());
                    buffer.drain(..end + 4);
                    while buffer.len() < length {
                        let mut chunk = [0u8; 4096];
                        let read = socket.read(&mut chunk).await.unwrap();
                        buffer.extend_from_slice(&chunk[..read]);
                    }
                    let body: Vec<u8> = buffer.drain(..length).collect();
                    seen.lock().unwrap().push(Seen {
                        line,
                        headers,
                        body,
                    });
                    let answer = answers.lock().unwrap().next().expect("an answer left");
                    let body = gzip(&answer.body);
                    let mut response = format!(
                        "HTTP/1.1 {} X\r\nContent-Type: {}\r\nContent-Encoding: gzip\r\nContent-Length: {}\r\n\r\n",
                        answer.status,
                        answer.content_type,
                        body.len()
                    )
                    .into_bytes();
                    response.extend_from_slice(&body);
                    socket.write_all(&response).await.unwrap();
                }
            });
        }
    });
    (address, seen)
}

struct Tokens;

#[async_trait]
impl TokenVault for Tokens {
    async fn token(
        &self,
        _account: &Account,
        _record_version: u64,
        fresh: bool,
    ) -> Result<AccessToken, Refusal> {
        Ok(AccessToken::new(
            if fresh { "token-2" } else { "token-1" }.to_owned(),
        ))
    }
}

fn forward(addresses: &[SocketAddr]) -> NativeForward<HttpConnector> {
    let hosts = addresses
        .iter()
        .map(|address| format!("http://{address}").parse().unwrap())
        .collect();
    NativeForward::with(Arc::new(Tokens), hosts, HttpConnector::new())
}

fn account() -> Account {
    Account {
        account_id: "acct-1".into(),
        credential_id: "oauth:google:one".into(),
        paid_credits: false,
    }
}

fn gemini_request() -> Value {
    json!({
        "contents": [{"role": "user", "parts": [{"text": "hello"}]}],
        "systemInstruction": {"parts": [{"text": "plan text"}]},
        "tools": [{"functionDeclarations": []}],
        "generationConfig": {"temperature": 1},
        "labels": {"client": "the agent's own label"},
    })
}

/// Allows a number of sends, then refuses as for a withdrawn catalog.
struct Allows(std::sync::Mutex<usize>);

#[async_trait]
impl crate::antigravity::gateway::CatalogCheck for Allows {
    async fn check(&self, _session: &crate::antigravity::gateway::Session) -> Result<(), Refusal> {
        let mut left = self.0.lock().unwrap();
        *left = left.checked_sub(1).ok_or_else(|| {
            Refusal::new(
                StatusCode::BAD_REQUEST,
                crate::antigravity::gateway::services::CATALOG_WITHDRAWN,
                "withdrawn",
            )
        })?;
        Ok(())
    }
}

fn session() -> crate::antigravity::gateway::Session {
    crate::antigravity::gateway::Session {
        session_ref: "session-1".into(),
        run: crate::antigravity::gateway::RunBinding {
            run_id: "run-1".into(),
            turn_id: "turn-1".into(),
            model: "google/gemini-4-neon".into(),
            route_id: ROUTE.into(),
            input_token_limit: 1,
            output_token_limit: 1,
            spend_admission_id: None,
        },
    }
}

async fn send(
    forward: &NativeForward<HttpConnector>,
    body: &Value,
    retry: bool,
    fresh: bool,
) -> Response<Body> {
    send_while(forward, body, retry, fresh, usize::MAX)
        .await
        .unwrap()
}

/// Send while the catalog's trust state allows `allowed` requests to the model.
async fn send_while<C: Connect + Clone + Send + Sync + 'static>(
    forward: &NativeForward<C>,
    body: &Value,
    retry: bool,
    fresh: bool,
    allowed: usize,
) -> Result<Response<Body>, Refusal> {
    let (allows, session) = (Allows(allowed.into()), session());
    let account = account();
    let agent = HeaderValue::from_static(AGENT);
    forward
        .send(ForwardCall {
            session_ref: "session-1",
            project: "proj-1",
            route_id: ROUTE,
            body,
            account: &account,
            record_version: 1,
            user_agent: Some(&agent),
            retry,
            fresh,
            catalog: crate::antigravity::gateway::CatalogGate {
                check: &allows,
                session: &session,
            },
        })
        .await
}

fn generations(seen: &Mutex<Vec<Seen>>) -> usize {
    seen.lock()
        .unwrap()
        .iter()
        .filter(|seen| seen.line.contains("streamGenerateContent"))
        .count()
}

#[tokio::test]
async fn a_withdrawn_catalog_sends_no_generation_to_any_host() {
    let (address, seen) = upstream(vec![models("MODEL_PLACEHOLDER_M534")]).await;
    let refusal = send_while(&forward(&[address]), &gemini_request(), false, false, 0)
        .await
        .expect_err("the request was sent");
    assert_eq!(refusal.code, "CATALOG_WITHDRAWN");
    assert_eq!(generations(&seen), 0);
}

fn closed_port() -> SocketAddr {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap()
}

#[tokio::test]
async fn a_catalog_withdrawn_while_the_first_host_is_tried_does_not_reach_the_next() {
    let (address, seen) = upstream(vec![models("MODEL_PLACEHOLDER_M534"), stream()]).await;
    let forward = forward(&[closed_port(), address]);
    let refusal = send_while(&forward, &gemini_request(), false, false, 1)
        .await
        .expect_err("the request reached the next host");
    assert_eq!(refusal.code, "CATALOG_WITHDRAWN");
    assert_eq!(generations(&seen), 0);
}

/// The first host took the request and may bill it, whatever became of its answer.
#[tokio::test]
async fn a_request_the_first_host_took_never_goes_to_the_second() {
    // Without a second answer the host closes the connection on the request.
    for refusal in [Some(refused(503)), None] {
        let breaks = refusal.is_none();
        let models = models("MODEL_PLACEHOLDER_M534");
        let (first, seen) = upstream([models].into_iter().chain(refusal).collect()).await;
        let (second, fallback) = upstream(vec![stream()]).await;
        let forward = forward(&[first, second]);
        let answer = send_while(&forward, &gemini_request(), false, false, 9).await;
        match answer {
            Ok(response) => assert_eq!((response.status().as_u16(), breaks), (503, false)),
            Err(refusal) => assert_eq!((refusal.code, breaks), (upload::BROKEN, true)),
        }
        assert_eq!(generations(&seen), 1);
        assert_eq!(generations(&fallback), 0);
    }
}

async fn text(response: Response<Body>) -> String {
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    String::from_utf8(bytes.to_vec()).unwrap()
}

fn names(seen: &Seen) -> Vec<&str> {
    seen.headers.iter().map(|(name, _)| name.as_str()).collect()
}

/// The order the agent's client sends its headers in and its envelope's keys in, from
/// AGAUTH's 1.5.23 capture.
const HEADERS: [&str; 6] = [
    "Host",
    "User-Agent",
    "Content-Length",
    "Authorization",
    "Content-Type",
    "Accept-Encoding",
];

#[tokio::test]
async fn a_request_goes_out_in_the_agents_own_form() {
    let (address, seen) = upstream(vec![models("MODEL_PLACEHOLDER_M534"), stream()]).await;
    let forward = forward(&[address]);
    let response = send(&forward, &gemini_request(), false, false).await;
    assert_eq!(response.status(), 200);
    assert_eq!(
        text(response).await,
        EVENTS,
        "the gzip body arrives decoded"
    );

    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 2);
    let (list, generation) = (&seen[0], &seen[1]);
    assert_eq!(list.line, "POST /v1internal:fetchAvailableModels HTTP/1.1");
    assert_eq!(
        generation.line,
        "POST /v1internal:streamGenerateContent?alt=sse HTTP/1.1"
    );
    for request in [list, generation] {
        assert_eq!(names(request), HEADERS);
        let value = |name: &str| {
            request
                .headers
                .iter()
                .find(|(header, _)| header == name)
                .map(|(_, value)| value.as_str())
        };
        assert_eq!(value("Host"), Some(address.to_string().as_str()));
        assert_eq!(value("User-Agent"), Some(AGENT));
        assert_eq!(
            value("Content-Length"),
            Some(request.body.len().to_string().as_str())
        );
        assert_eq!(value("Authorization"), Some("Bearer token-1"));
        assert_eq!(value("Content-Type"), Some("application/json"));
        assert_eq!(value("Accept-Encoding"), Some("gzip"));
    }
    assert_eq!(list.body, br#"{"project":"proj-1"}"#);

    let text = String::from_utf8(generation.body.clone()).unwrap();
    let keys = |object: &str| -> Vec<String> {
        let value: Value = serde_json::from_str(object).unwrap();
        let mut keys: Vec<(usize, String)> = value
            .as_object()
            .unwrap()
            .keys()
            .map(|key| (object.find(&format!("\"{key}\":")).unwrap(), key.clone()))
            .collect();
        keys.sort();
        keys.into_iter().map(|(_, key)| key).collect()
    };
    assert_eq!(
        keys(&text),
        [
            "project",
            "requestId",
            "request",
            "model",
            "userAgent",
            "requestType"
        ]
    );
    let envelope: Value = serde_json::from_str(&text).unwrap();
    let inner = &text[text.find("\"request\":{").unwrap()..];
    let positions: Vec<usize> = [
        "contents",
        "systemInstruction",
        "tools",
        "labels",
        "generationConfig",
        "sessionId",
    ]
    .iter()
    .map(|key| inner.find(&format!("\"{key}\":")).unwrap())
    .collect();
    assert!(
        positions.windows(2).all(|pair| pair[0] < pair[1]),
        "the inner request's keys follow the agent's order: {positions:?}"
    );
    assert_eq!(envelope["project"], "proj-1");
    assert_eq!(envelope["model"], ROUTE);
    assert_eq!(envelope["userAgent"], "antigravity");
    assert_eq!(envelope["requestType"], "agent");
    let labels = &envelope["request"]["labels"];
    assert_eq!(labels["model_enum"], "MODEL_PLACEHOLDER_M534");
    assert_eq!(labels["trajectory_source"], "CORTEX_TRAJECTORY_SOURCE_CLI");
    assert_eq!(labels["last_step_index"], "0");
    assert!(
        labels.get("client").is_none(),
        "the agent's own labels are replaced"
    );
    assert_eq!(
        envelope["request"]["contents"],
        gemini_request()["contents"]
    );
}

#[tokio::test]
async fn the_model_list_is_read_once_per_login_and_steps_rise() {
    let (address, seen) = upstream(vec![
        models("MODEL_PLACEHOLDER_M534"),
        stream(),
        stream(),
        stream(),
    ])
    .await;
    let forward = forward(&[address]);
    let body = gemini_request();
    for (retry, _) in [(false, 0), (true, 0), (false, 1)] {
        text(send(&forward, &body, retry, false).await).await;
    }
    let seen = seen.lock().unwrap();
    let lines: Vec<&str> = seen.iter().map(|seen| seen.line.as_str()).collect();
    assert_eq!(
        lines
            .iter()
            .filter(|line| line.contains("fetchAvailableModels"))
            .count(),
        1
    );
    let steps: Vec<String> = seen[1..]
        .iter()
        .map(|seen| {
            let envelope: Value = serde_json::from_slice(&seen.body).unwrap();
            envelope["request"]["labels"]["last_step_index"]
                .as_str()
                .unwrap()
                .to_owned()
        })
        .collect();
    assert_eq!(
        steps,
        ["0", "0", "1"],
        "a retry keeps its step, a new request takes the next"
    );
}

#[tokio::test]
async fn a_session_new_to_this_process_continues_from_its_history() {
    let (address, seen) = upstream(vec![models("MODEL_PLACEHOLDER_M534"), stream()]).await;
    let forward = forward(&[address]);
    let mut body = gemini_request();
    body["contents"] = json!([
        {"role": "user", "parts": [{"text": "a"}]},
        {"role": "model", "parts": [{"text": "b"}]},
        {"role": "user", "parts": [{"text": "c"}]},
        {"role": "model", "parts": [{"text": "d"}]},
        {"role": "user", "parts": [{"text": "e"}]},
    ]);
    text(send(&forward, &body, false, false).await).await;
    let seen = seen.lock().unwrap();
    let envelope: Value = serde_json::from_slice(&seen[1].body).unwrap();
    assert_eq!(envelope["request"]["labels"]["last_step_index"], "2");
}

#[tokio::test]
async fn a_model_list_refused_with_a_project_is_read_again_without_one() {
    let (address, seen) = upstream(vec![
        refused(403),
        models("MODEL_PLACEHOLDER_M534"),
        stream(),
    ])
    .await;
    let forward = forward(&[address]);
    assert_eq!(
        send(&forward, &gemini_request(), false, false)
            .await
            .status(),
        200
    );
    let seen = seen.lock().unwrap();
    assert_eq!(seen[0].body, br#"{"project":"proj-1"}"#);
    assert_eq!(seen[1].body, b"{}");
}

#[tokio::test]
async fn a_refused_model_list_is_answered_as_the_upstream_refused_it() {
    let (address, _) = upstream(vec![refused(401)]).await;
    let forward = forward(&[address]);
    let response = send(&forward, &gemini_request(), false, false).await;
    assert_eq!(
        response.status(),
        401,
        "the gateway classifies it as a refused generation"
    );
    let body: Value = serde_json::from_str(&text(response).await).unwrap();
    assert_eq!(body["error"]["status"], "PERMISSION_DENIED");
}

#[tokio::test]
async fn a_renewed_token_is_read_after_a_refusal() {
    let (address, seen) = upstream(vec![models("MODEL_PLACEHOLDER_M534"), stream()]).await;
    let forward = forward(&[address]);
    text(send(&forward, &gemini_request(), true, true).await).await;
    let seen = seen.lock().unwrap();
    assert!(seen[1]
        .headers
        .contains(&("Authorization".to_owned(), "Bearer token-2".to_owned())));
}

#[tokio::test]
async fn an_unreachable_host_falls_back_to_the_next() {
    let (address, seen) = upstream(vec![models("MODEL_PLACEHOLDER_M534"), stream()]).await;
    let forward = forward(&[closed_port(), address]);
    assert_eq!(
        send(&forward, &gemini_request(), false, false)
            .await
            .status(),
        200
    );
    assert_eq!(seen.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn a_route_the_list_does_not_name_is_refused_without_a_generation() {
    let (address, seen) = upstream(vec![Answer {
        status: 200,
        content_type: "application/json",
        body: br#"{"models":{}}"#.to_vec(),
    }])
    .await;
    let forward = forward(&[address]);
    let response = send(&forward, &gemini_request(), false, false).await;
    assert_eq!(response.status(), 404);
    assert_eq!(
        seen.lock().unwrap().len(),
        1,
        "no generation request was sent"
    );
}

#[tokio::test]
async fn a_request_without_the_agents_user_agent_is_refused_before_any_send() {
    let (address, seen) = upstream(vec![]).await;
    let forward = forward(&[address]);
    let account = account();
    let body = gemini_request();
    let (allows, session) = (Allows(usize::MAX.into()), session());
    let refusal = forward
        .send(ForwardCall {
            session_ref: "session-1",
            project: "proj-1",
            route_id: ROUTE,
            body: &body,
            account: &account,
            record_version: 1,
            user_agent: None,
            retry: false,
            fresh: false,
            catalog: crate::antigravity::gateway::CatalogGate {
                check: &allows,
                session: &session,
            },
        })
        .await
        .unwrap_err();
    assert_eq!(refusal.status, 400);
    assert!(seen.lock().unwrap().is_empty());
}

/// The proxy may know only one of Google's hosts. When it lets nobody through, the run ends with
/// that, also when the first question was the one for the models.
#[test]
fn a_request_takes_the_computers_proxy_and_the_host_it_lets_through() {
    use crate::upstream_tls::proxy_tests::{in_a_process_of_its_own, Answers, Certificate, Proxy};
    let name = "antigravity::gateway::native_forward::tests::\
                a_request_takes_the_computers_proxy_and_the_host_it_lets_through";
    const CODE: &str = "THALAMUS_TEST_EXPECTED_FAULT";
    let (daily, other) = (
        "daily-cloudcode-pa.googleapis.com",
        "cloudcode-pa.googleapis.com",
    );
    let folder = tempfile::tempdir().unwrap();
    let certificate = Certificate::new(folder.path(), &[daily, other]);
    let models = r#"{"models":{"gemini-4-neon-low":{"model":"MODEL_PLACEHOLDER_M534"}}}"#;
    for (answers, code, asked) in [
        // The list of models, then the request itself.
        (
            Answers::RefusesOnly("daily-"),
            "",
            vec![daily, other, daily, other],
        ),
        (Answers::Refuses(403), "proxy_refused", vec![daily, other]),
        (Answers::Refuses(407), "proxy_wants_sign_in", vec![daily]),
    ] {
        let proxy = Proxy::start(answers, certificate.server(models));
        let url = proxy.url();
        let settings = [("HTTPS_PROXY", &*url), certificate.trusted(), (CODE, code)];
        if in_a_process_of_its_own(name, &settings) {
            let asked: Vec<_> = asked.iter().map(|host| format!("{host}:443")).collect();
            assert_eq!(proxy.asked(), asked);
            continue;
        }
        let mut runtime = tokio::runtime::Builder::new_current_thread();
        let answer = runtime.enable_all().build().unwrap().block_on(async {
            let forward = NativeForward::new(Arc::new(Tokens)).unwrap();
            send_while(&forward, &gemini_request(), false, false, usize::MAX).await
        });
        let code = std::env::var(CODE).unwrap();
        if code.is_empty() {
            assert_eq!(answer.unwrap().status(), 200);
        } else {
            let refusal = answer.expect_err("the proxy refused");
            assert!(!upload::was_sent(&refusal));
            let error = refusal.error();
            assert_eq!(
                (&*error.class, &*error.provider_code),
                ("permanent", &*code)
            );
            let place = std::env::var("HTTPS_PROXY").unwrap();
            assert!(error.message.contains(&place), "{error:?}");
        }
        return;
    }
}
