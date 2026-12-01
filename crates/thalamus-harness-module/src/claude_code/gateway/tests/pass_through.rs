//! The gateway's pass-through mode (`pass_through.rs`), which only a build with the
//! `test-support` feature has: a request goes out with the `Authorization` header Claude
//! Code itself sent, unchanged, after the same checks as any other, and that header is
//! never logged.

use super::*;

/// The credential Claude Code's own sign-in sends: a token no test vault holds.
const OWN_TOKEN: &str = "sk-ant-oat01-the-tests-own-sign-in";

/// [`OWN_TOKEN`] as Claude Code sends it.
fn own_authorization() -> String {
    format!("Bearer {OWN_TOKEN}")
}

/// A pass-through gateway in front of the stand-in provider, serving the captured
/// session. The rig's vault is connected to nothing: this gateway reads none.
async fn pass_rig() -> Rig {
    let provider = provider().await;
    let sessions = Arc::new(Sessions::default());
    let secret = LaunchSecret::generate();
    sessions.hosted.lock().unwrap().insert(
        SESSION.to_owned(),
        HostedSession {
            session_ref: SESSION_REF.to_owned(),
            launch_secret: secret.clone(),
            image_notes: None,
            continuations_out: false,
            resume_continuations_out: false,
        },
    );
    let gateway = Gateway::start_pass_through(
        Upstream::plain_http(&provider.authority).unwrap(),
        sessions.clone(),
    )
    .await
    .unwrap();
    Rig {
        gateway,
        provider,
        sessions,
        vault: Arc::new(FakeVault::new()),
        secret,
    }
}

/// Edit a captured request's headers into what a pass-through launch of Claude Code sends:
/// no API key, its own sign-in as `Authorization`, and the launch key in its own header.
fn signed_in(secret: &LaunchSecret) -> impl FnOnce(&mut Vec<(String, String)>) + '_ {
    move |headers| {
        headers.retain(|(name, _)| name != "x-api-key" && name != "authorization");
        headers.push(("authorization".to_owned(), own_authorization()));
        headers.push((LAUNCH_KEY_HEADER.to_owned(), secret.expose().to_owned()));
    }
}

/// The provider receives Claude Code's own `Authorization` header byte for byte, and
/// neither the launch key nor an API key; the rest goes as the vault's requests go: the
/// body in the model's tool names, the OAuth beta and app header, Claude Code's session
/// header. The answer streams back to Claude Code under its own tool names.
#[tokio::test]
async fn a_pass_through_gateway_sends_claude_codes_own_authorization_unchanged() {
    let rig = pass_rig().await;
    let captured = &main_requests()[0];
    let answer = rig.send_captured(captured, signed_in(&rig.secret)).await;
    assert_eq!(
        answer.status,
        StatusCode::OK,
        "{}",
        String::from_utf8_lossy(&answer.body)
    );
    let received = rig.provider.received.lock().unwrap();
    assert_eq!(received.len(), 1);
    let got = &received[0];
    let authorization: Vec<&[u8]> = got
        .headers
        .get_all("authorization")
        .iter()
        .map(HeaderValue::as_bytes)
        .collect();
    assert_eq!(authorization, [own_authorization().as_bytes()]);
    assert!(got.headers.get(LAUNCH_KEY_HEADER).is_none());
    assert!(got.headers.get("x-api-key").is_none());
    let secret = rig.secret.expose().as_bytes();
    assert!(got
        .headers
        .values()
        .all(|value| !contains(value.as_bytes(), secret)));
    assert!(!contains(&got.body, secret));
    assert_eq!(
        String::from_utf8(got.body.clone()).unwrap(),
        model_view(&captured.body)
    );
    assert_eq!(
        got.headers["anthropic-beta"],
        format!("{},oauth-2025-04-20", header(captured, "anthropic-beta"))
    );
    assert_eq!(got.headers["x-app"], "cli");
    assert_eq!(got.headers[SESSION_HEADER], SESSION);
    assert!(String::from_utf8(answer.body)
        .unwrap()
        .contains("\"name\":\"mcp__thalamus__echo\""));
}

/// A pass-through gateway refuses what its checks refuse, and the provider receives none
/// of it: the launch key given as Claude Code's API key (as a vault launch sends it) and a
/// wrong launch key are unauthorized; a request without Claude Code's own `Authorization`,
/// or with two, has nothing to go out with; a history the provider would refuse fails the
/// outbound checks.
#[tokio::test]
async fn a_pass_through_gateway_refuses_what_its_checks_refuse_and_sends_nothing() {
    let rig = pass_rig().await;
    let captured = &main_requests()[1];
    let as_api_key = rig
        .send_captured(captured, |headers| {
            headers.push(("authorization".to_owned(), own_authorization()));
        })
        .await;
    assert_eq!(as_api_key.status, StatusCode::UNAUTHORIZED);
    let wrong_key = rig
        .send_captured(captured, |headers| {
            signed_in(&rig.secret)(headers);
            headers.retain(|(name, _)| name != LAUNCH_KEY_HEADER);
            headers.push((
                LAUNCH_KEY_HEADER.to_owned(),
                LaunchSecret::generate().expose().to_owned(),
            ));
        })
        .await;
    assert_eq!(wrong_key.status, StatusCode::UNAUTHORIZED);
    for (what, edit) in [("no Authorization", 0), ("two Authorization headers", 2)] {
        let answer = rig
            .send_captured(captured, |headers| {
                signed_in(&rig.secret)(headers);
                headers.retain(|(name, _)| name != "authorization");
                for _ in 0..edit {
                    headers.push(("authorization".to_owned(), own_authorization()));
                }
            })
            .await;
        assert_eq!(answer.status, StatusCode::BAD_REQUEST, "{what}");
        assert!(
            String::from_utf8_lossy(&answer.body).contains("Authorization header"),
            "{what}: {}",
            String::from_utf8_lossy(&answer.body)
        );
    }
    // The tool results dropped, leaving the calls before them unanswered.
    let mut body: Value = serde_json::from_str(&captured.body).unwrap();
    body["messages"]
        .as_array_mut()
        .unwrap()
        .retain(|message| !message.to_string().contains("tool_result"));
    let mut headers: Vec<(String, String)> = captured
        .headers
        .iter()
        .filter(|(name, _)| !matches!(name.as_str(), "host" | "content-length" | "connection"))
        .cloned()
        .collect();
    signed_in(&rig.secret)(&mut headers);
    let answer = rig
        .send(
            Method::POST,
            &captured.path,
            &headers,
            body.to_string().as_bytes(),
        )
        .await;
    assert_eq!(answer.status, StatusCode::BAD_REQUEST);
    assert!(String::from_utf8_lossy(&answer.body).contains("does not answer"));
    assert_eq!(rig.received(), 0);
}

/// No event or span a pass-through request logs holds the credential it forwards: not for
/// a request the provider served, one the provider refused, or one the gateway refused.
#[tokio::test]
async fn a_pass_through_gateway_never_logs_the_authorization_it_forwards() {
    let log = Everything::default();
    let _capture = crate::test_tracing::enter(log.clone());
    let rig = pass_rig().await;
    rig.provider
        .replies
        .lock()
        .unwrap()
        .extend([default_reply(), unauthorized_reply()]);
    let served = rig
        .send_captured(&main_requests()[0], signed_in(&rig.secret))
        .await;
    assert_eq!(served.status, StatusCode::OK);
    let refused_upstream = rig
        .send_captured(&main_requests()[0], signed_in(&rig.secret))
        .await;
    assert_eq!(refused_upstream.status, StatusCode::UNAUTHORIZED);
    let refused_here = rig
        .send_captured(&main_requests()[0], |headers| {
            signed_in(&rig.secret)(headers);
            headers.push(("authorization".to_owned(), own_authorization()));
        })
        .await;
    assert_eq!(refused_here.status, StatusCode::BAD_REQUEST);
    let logged = log.0.lock().unwrap().join("\n");
    // The capture saw the gateway's lines, so their absence of the token means something.
    assert_eq!(
        logged
            .matches("gateway request on Claude Code's own sign-in")
            .count(),
        2,
        "{logged}"
    );
    assert!(logged.contains("the gateway refused a request"), "{logged}");
    assert!(!logged.contains(OWN_TOKEN), "{logged}");
}

/// Every event and span field logged, each event as its level, target and fields.
#[derive(Clone, Default)]
struct Everything(Arc<Mutex<Vec<String>>>);

/// Each field of an event or span as `name=value`.
struct Fields(Vec<String>);

impl tracing::field::Visit for Fields {
    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        self.0.push(format!("{}={value}", field.name()));
    }
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.0.push(format!("{}={value:?}", field.name()));
    }
}

impl crate::test_tracing::Capture for Everything {
    fn event(&self, event: &tracing::Event<'_>) {
        let mut fields = Fields(Vec::new());
        event.record(&mut fields);
        let metadata = event.metadata();
        self.0.lock().unwrap().push(format!(
            "{} {} {}",
            metadata.level(),
            metadata.target(),
            fields.0.join(" ")
        ));
    }
    fn new_span(&self, attributes: &tracing::span::Attributes<'_>) {
        let mut fields = Fields(Vec::new());
        attributes.record(&mut fields);
        self.0.lock().unwrap().push(format!(
            "span {} {}",
            attributes.metadata().name(),
            fields.0.join(" ")
        ));
    }
    fn record(&self, values: &tracing::span::Record<'_>) {
        let mut fields = Fields(Vec::new());
        values.record(&mut fields);
        self.0
            .lock()
            .unwrap()
            .push(format!("span record {}", fields.0.join(" ")));
    }
}
