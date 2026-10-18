use super::*;
use thalamus_harness::mcp_front::test_support::{self, ControlledCarrier, Reply};

#[tokio::test]
async fn refusals_read_the_upload_before_answering() {
    let (server, _, carrier) = quick_server().await;
    test_support::refusals_wait_for_upload(server.front.address(), server.authorization()).await;
    assert!(carrier.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn incomplete_uploads_have_a_short_deadline() {
    let (server, _, _) = quick_server().await;
    test_support::incomplete_uploads_are_bounded(server.front.address(), server.authorization())
        .await;
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn macos_refusals_survive_connection_close_without_reset() {
    let (server, _, _) = quick_server().await;
    for _ in 0..64 {
        test_support::refusals_survive_full_upload(server.front.address(), server.authorization())
            .await;
    }
}

#[tokio::test]
async fn carrier_budget_is_not_clamped_to_codex_fallback() {
    let owners = Arc::new(Owners::default());
    owners.insert("known", "head");
    let carrier = ControlledCarrier::new(
        Some(Duration::from_millis(200)),
        Reply::EchoAfter(Duration::from_millis(30)),
    );
    let server = McpServer::bind(
        catalog(),
        owners,
        carrier,
        limits(Duration::ZERO, Duration::from_millis(5)),
    )
    .await
    .unwrap();
    let result = rpc(&server, "tools/call", call("known", "declared")).await;
    assert_eq!(result["result"]["isError"], false, "{result}");
}
