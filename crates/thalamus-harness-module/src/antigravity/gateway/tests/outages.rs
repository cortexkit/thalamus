//! What the agent's chat does while Google can't be reached, limits it, or refuses it.
use super::*;
use crate::runner::host_retry::RetryTime;
use cortexkit_role_llm_runner::run::RunReason;

/// What a billing row says of a request nobody knows the cost of.
const UNKNOWN: &str = r#"{"usage":{}}"#;

fn refusal(status: u16, name: &str, words: &str) -> Reply {
    let status = StatusCode::from_u16(status).unwrap();
    Reply::Error(
        status,
        json!({"error": {"code": status.as_u16(), "status": name, "message": words}}),
    )
}

fn terminal(fixture: &Fixture) -> Option<RunError> {
    fixture.terminal.borrow().clone()
}

/// The gateway asks again itself, says each time that the run waits and what for, and after
/// the last try the run ends with Google's own refusal. No later request of it goes out.
#[tokio::test]
async fn google_s_trouble_is_waited_out_and_then_ends_the_run_with_google_s_words() {
    for (status, reason, words) in [
        (500, RunReason::ProviderRetry, "Internal error."),
        (503, RunReason::ServerBusy, "The model is overloaded."),
        (429, RunReason::RateLimited, "Too many requests."),
    ] {
        let replies = (0..9).map(|_| refusal(status, "SOME_STATUS", words));
        let fixture = Fixture::new(replies.collect(), IdentityRender).await;
        for _ in 0..2 {
            assert_eq!(fixture.generate(planner()).await.0.as_u16(), status);
        }
        assert_eq!(fixture.upstream.seen.lock().unwrap().len(), 9);
        let told = fixture.services.waits_told.lock().unwrap();
        assert_eq!(told.len(), 16, "{told:?}");
        for (at, pair) in told.chunks(2).enumerate() {
            let wait = pair[0].as_ref().expect("a wait began");
            assert_eq!(wait.attempt as usize, at + 1);
            assert_eq!(wait.reason, reason);
            assert!(matches!(wait.when, RetryTime::After(_)));
            assert_eq!(pair[1], None, "the wait never ended");
        }
        let error = terminal(&fixture).expect("the run goes on");
        assert_eq!(
            (error.class.as_str(), error.status),
            ("transient", Some(status))
        );
        assert_eq!(error.provider_code, "provider_error");
        assert_eq!(error.provider_detail_code.as_deref(), Some("SOME_STATUS"));
        assert!(error.message.contains(words), "{error:?}");
        let rows = fixture.services.rows.lock().unwrap();
        assert_eq!(rows.len(), 9);
        assert!(rows
            .iter()
            .all(|row| row.usage_json.as_deref() == Some(UNKNOWN)));
    }
}

#[tokio::test]
async fn a_request_google_answers_on_a_later_try_goes_on_as_if_nothing_was() {
    let replies = vec![
        refusal(503, "UNAVAILABLE", ""),
        refusal(500, "INTERNAL", ""),
        success(),
    ];
    let fixture = Fixture::new(replies, IdentityRender).await;
    assert_eq!(fixture.generate(planner()).await.0, StatusCode::OK);
    assert_eq!(terminal(&fixture), None);
    assert_eq!(fixture.gateway.unanswered("session"), None);
    let seen = fixture.upstream.seen.lock().unwrap();
    assert_eq!(seen.len(), 3);
    assert_eq!(seen[0].1, seen[2].1);
}

/// Nothing another try could change: the run ends at once, with what Google said.
#[tokio::test]
async fn a_refused_request_ends_the_run_at_once_with_google_s_words() {
    for (status, words, class, code) in [
        (400, "Bad argument.", "permanent", "provider_error"),
        (
            400,
            "The input token count (1250000) exceeds the maximum number of tokens allowed (1048576).",
            "permanent",
            "context_overflow",
        ),
        (403, "Permission denied.", "auth_required", "provider_error"),
        (404, "No such model.", "permanent", "provider_error"),
    ] {
        let fixture = Fixture::new(vec![refusal(status, "NAME", words)], IdentityRender).await;
        assert_eq!(fixture.generate(planner()).await.0.as_u16(), status);
        assert_eq!(fixture.upstream.seen.lock().unwrap().len(), 1);
        assert!(fixture.services.waits_told.lock().unwrap().is_empty());
        let error = terminal(&fixture).unwrap_or_else(|| panic!("{words}: the run goes on"));
        assert_eq!((error.class.as_str(), error.provider_code.as_str()), (class, code));
        assert!(error.message.contains(words), "{error:?}");
    }
}

#[tokio::test]
async fn google_http_content_safety_refusal_ends_the_run_at_once() {
    let words = "The response was blocked by content safety filters.";
    let fixture = Fixture::new(
        vec![refusal(400, "FAILED_PRECONDITION", words)],
        IdentityRender,
    )
    .await;
    assert_eq!(fixture.generate(planner()).await.0.as_u16(), 400);
    assert_eq!(fixture.upstream.seen.lock().unwrap().len(), 1);
    assert!(fixture.services.waits_told.lock().unwrap().is_empty());
    let error = terminal(&fixture).expect("the run goes on");
    assert_eq!(
        (error.class.as_str(), error.provider_code.as_str()),
        ("permanent", "content_filter")
    );
    assert_eq!(error.status, Some(400));
    assert_eq!(
        error.provider_detail_code.as_deref(),
        Some("FAILED_PRECONDITION")
    );
    assert_eq!(
        error.message,
        format!("Google refused the request. Google says: {words}")
    );
}

/// The connection broke in the middle of a refusal. Google's reason is lost, so the request goes
/// out again instead of ending the run for a reason that nobody read.
#[tokio::test]
async fn a_refusal_that_breaks_off_is_asked_again() {
    for status in [StatusCode::FORBIDDEN, StatusCode::BAD_REQUEST] {
        let fixture = Fixture::new(vec![Reply::Broken(status), success()], IdentityRender).await;
        assert_eq!(fixture.generate(planner()).await.0, StatusCode::OK);
        assert_eq!(fixture.upstream.seen.lock().unwrap().len(), 2);
        assert_eq!(terminal(&fixture), None);
    }
}

/// A title is made beside the chat. Its failure costs neither the chat's run nor its time.
#[tokio::test]
async fn a_title_google_refuses_ends_no_run_and_is_not_asked_for_again() {
    let title = json!({"systemInstruction": {"parts": [{"text": "You are a conversation title generator. Name this chat."}]}});
    for status in [400, 503] {
        let fixture =
            Fixture::new(vec![refusal(status, "NAME", ""), success()], IdentityRender).await;
        assert_eq!(fixture.generate(title.clone()).await.0.as_u16(), status);
        assert_eq!(fixture.upstream.seen.lock().unwrap().len(), 1);
        assert_eq!(terminal(&fixture), None);
        assert_eq!(fixture.gateway.unanswered("session"), None);
        assert_eq!(fixture.generate(planner()).await.0, StatusCode::OK);
    }
}

fn stream(chunks: Vec<&'static str>) -> Reply {
    Reply::Stream {
        chunks,
        stays_open: false,
    }
}

#[tokio::test]
async fn what_google_blocks_for_safety_ends_the_run_and_says_so() {
    for (event, reason) in [
        ("data: {\"response\":{\"candidates\":[{\"finishReason\":\"SAFETY\"}]}}\n\n", "SAFETY"),
        ("data: {\"response\":{\"promptFeedback\":{\"blockReason\":\"PROHIBITED_CONTENT\"}}}\n\n", "PROHIBITED_CONTENT"),
    ] {
        let fixture = Fixture::new(vec![stream(vec![event])], IdentityRender).await;
        let _ = fixture.begin(planner()).await;
        let error = terminal(&fixture).expect("the run goes on");
        assert_eq!((error.class.as_str(), error.provider_code.as_str()), ("permanent", "content_filter"));
        assert_eq!(error.provider_detail_code.as_deref(), Some(reason));
    }
}

/// The agent asks again by itself after an answer that broke off. If it doesn't, the run ends
/// with why; once a later request is answered, that is forgotten.
#[tokio::test]
async fn an_answer_that_breaks_off_is_what_the_run_ends_with_until_another_is_whole() {
    let half = stream(vec!["data: {\"response\":{\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"Half\"}]}}]}}\n\n"]);
    let fixture = Fixture::new(vec![half, success()], IdentityRender).await;
    let _ = fixture.begin(planner()).await;
    let error = fixture.gateway.unanswered("session").expect("forgotten");
    assert_eq!(error.class, "transient");
    assert!(error.message.contains("broke"), "{error:?}");
    assert_eq!(terminal(&fixture), None, "the agent may ask again");
    assert_eq!(fixture.generate(planner()).await.0, StatusCode::OK);
    assert_eq!(fixture.gateway.unanswered("session"), None);
}

/// Every send ends without an answer, as `refusal` says.
struct NeverAnswers {
    refusal: Refusal,
    sends: Arc<std::sync::atomic::AtomicUsize>,
}

#[async_trait]
impl Forward for NeverAnswers {
    async fn send(&self, _call: ForwardCall<'_>) -> Result<Response<Body>, Refusal> {
        self.sends.fetch_add(1, Ordering::SeqCst);
        Err(self.refusal.clone())
    }
}

/// Without a connection nothing was sent, so nothing is billed. A connection that broke is
/// tried again, but each send may have cost something, and nobody knows what. After a silence
/// the request isn't sent a second time, and neither is one that ended at a certificate or
/// that the proxy refused.
#[tokio::test]
async fn a_request_without_an_answer_is_billed_as_unknown_and_never_repeated_after_a_silence() {
    let refusal = |code| Refusal::new(StatusCode::BAD_GATEWAY, code, "no answer");
    use crate::runner::connection::Fault;
    let faulty = |fault| upload::faulty(fault, None);
    for (refusal, sends, rows, class, provider_code) in [
        (
            refusal(upload::UNREACHABLE),
            9,
            0,
            "transient",
            "connection_failed",
        ),
        (refusal(upload::BROKEN), 9, 9, "transient", "provider_error"),
        (
            refusal(upload::SILENT),
            1,
            1,
            "transient",
            "response_deadline",
        ),
        (faulty(Fault::Untrusted), 1, 0, "permanent", "tls_untrusted"),
        (
            faulty(Fault::ProxyUnreachable),
            9,
            0,
            "transient",
            "proxy_unreachable",
        ),
        (
            faulty(Fault::ProxyRefused),
            1,
            0,
            "permanent",
            "proxy_refused",
        ),
        (
            faulty(Fault::ProxyWantsSignIn),
            1,
            0,
            "permanent",
            "proxy_wants_sign_in",
        ),
    ] {
        let code = refusal.code;
        let sent = Arc::<std::sync::atomic::AtomicUsize>::default();
        let forward = NeverAnswers {
            refusal,
            sends: sent.clone(),
        };
        let fixture = Fixture::with_deps(vec![], |address, services| GatewayDeps {
            forward: Arc::new(forward),
            ..deps(address, services, IdentityRender)
        })
        .await;
        assert_eq!(fixture.generate(planner()).await.0, StatusCode::BAD_GATEWAY);
        assert_eq!(sent.load(Ordering::SeqCst), sends, "{code}");
        assert_eq!(
            fixture.services.waits_told.lock().unwrap().len(),
            2 * (sends - 1)
        );
        let billed = fixture.services.rows.lock().unwrap();
        assert_eq!(billed.len(), rows, "{code}");
        for row in billed.iter() {
            assert_eq!(row.outcome.as_deref(), Some("failed"));
            assert_eq!(row.usage_json.as_deref(), Some(UNKNOWN));
        }
        let error = terminal(&fixture).expect("the run goes on");
        assert_eq!(
            (error.class.as_str(), error.provider_code.as_str()),
            (class, provider_code)
        );
    }
}
