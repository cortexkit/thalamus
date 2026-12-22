//! What the gateway sends once the model catalog a run was started with is not trusted.
use super::*;

fn refused_run() -> (String, TrustRefusal) {
    (SESSION_REF.to_owned(), TrustRefusal::Withdrawn)
}

/// Nothing reaches the provider, and nothing is billed. The run is told why, and Claude
/// Code asking again gets the same answer, even if the catalog is trusted again by then.
#[tokio::test]
async fn a_run_of_a_withdrawn_catalog_sends_nothing() {
    let rig = rig().await;
    *rig.sessions.catalog_allows.lock().unwrap() = Some(0);
    let captured = &main_requests()[0];
    let answer = rig.send_captured(captured, |_| {}).await;
    assert_eq!(answer.status, StatusCode::BAD_REQUEST);
    assert_eq!(answer.headers["x-should-retry"], "false");
    let error: Value = serde_json::from_slice(&answer.body).unwrap();
    assert_eq!(error["error"]["type"], "invalid_request_error");
    assert_eq!(
        error["error"]["message"],
        "thalamus gateway: the model step was refused (catalog_withdrawn): The model list this \
         agent was started with is no longer trusted, so nothing was sent."
    );
    *rig.sessions.catalog_allows.lock().unwrap() = None;
    let again = rig.send_captured(captured, |_| {}).await;
    assert_eq!(again.status, StatusCode::BAD_REQUEST);
    assert_eq!(again.body, answer.body);
    assert_eq!(again.headers["x-should-retry"], "false");

    assert_eq!(rig.received(), 0);
    assert_eq!(
        *rig.sessions.catalog_refusals.lock().unwrap(),
        [refused_run()]
    );
    assert!(rig.sessions.billing_reports().is_empty());
    assert!(rig.sessions.step_forwards.lock().unwrap().is_empty());

    // The next run starts with the catalog that is trusted now.
    rig.sessions.run.fetch_add(1, Ordering::SeqCst);
    let next = rig.send_captured(captured, |_| {}).await;
    assert_eq!(next.status, StatusCode::OK);
    assert_eq!(rig.received(), 1);
}

/// The gateway sends a request again itself after the provider refused its token. A
/// withdrawal in between stops that second send.
#[tokio::test]
async fn a_catalog_withdrawn_before_a_retry_stops_the_retry() {
    let rig = rig().await;
    rig.vault.tokens.lock().unwrap().insert(
        ONE.to_owned(),
        VecDeque::from([("token-old".to_owned(), 1), ("token-new".to_owned(), 2)]),
    );
    rig.provider
        .replies
        .lock()
        .unwrap()
        .push_back(unauthorized_reply());
    *rig.sessions.catalog_allows.lock().unwrap() = Some(1);
    let answer = rig.send_captured(&main_requests()[0], |_| {}).await;
    assert_eq!(answer.status, StatusCode::BAD_REQUEST);
    assert_eq!(rig.received(), 1);
    assert_eq!(
        *rig.sessions.catalog_refusals.lock().unwrap(),
        [refused_run()]
    );
}

/// A fork's question extends one of the session's requests, so it needs the same trust.
#[tokio::test]
async fn a_fork_of_a_withdrawn_catalog_asks_nothing() {
    let rig = rig().await;
    let sent = rig.send_captured(&main_requests()[0], |_| {}).await;
    assert_eq!(sent.status, StatusCode::OK);
    let lane = rig.gateway.forks();
    let base = eventually(|| lane.base(SESSION_REF, step_now_ms())).await;
    *rig.sessions.catalog_allows.lock().unwrap() = Some(0);
    let stop = tokio::sync::watch::Sender::new(false);
    let answer = lane
        .ask(
            &base,
            ForkAsk {
                #[cfg(feature = "test-support")]
                test_fork_id: None,
                effort: None,
                branch: &[],
                question: "Is anything sent?",
                max_tokens: None,
                account: None,
                limit: Duration::from_secs(10),
                stop: &stop,
            },
        )
        .await;
    assert_eq!(
        answer.err().as_deref(),
        Some(TrustRefusal::Withdrawn.message())
    );
    assert_eq!(rig.received(), 1);
}
