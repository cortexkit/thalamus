use super::*;
use thalamus_harness::mcp_front::test_support::{self, ControlledCarrier, Reply};

#[tokio::test]
async fn refusals_read_the_upload_before_answering() {
    let (server, _, carrier) = bind_server(Duration::ZERO).await;
    test_support::refusals_wait_for_upload(server.front.address(), server.authorization()).await;
    assert!(carrier.0.lock().unwrap().is_empty());
}

#[tokio::test]
async fn incomplete_uploads_have_a_short_deadline() {
    let (server, _, _) = bind_server(Duration::ZERO).await;
    test_support::incomplete_uploads_are_bounded(server.front.address(), server.authorization())
        .await;
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn macos_refusals_survive_connection_close_without_reset() {
    let (server, _, _) = bind_server(Duration::ZERO).await;
    for _ in 0..64 {
        test_support::refusals_survive_full_upload(server.front.address(), server.authorization())
            .await;
    }
}

#[tokio::test]
async fn declared_deadline_stops_a_claude_call() {
    let owners = Arc::new(Owners::default());
    owners.insert("known", "head");
    let carrier = ControlledCarrier::new(Some(Duration::from_millis(20)), Reply::Pending);
    let server = McpServer::bind(catalog(), owners, carrier.clone(), Duration::ZERO)
        .await
        .unwrap();
    let start = Instant::now();
    let result = tokio::time::timeout(
        Duration::from_secs(1),
        rpc(&server, "tools/call", call("known", "slow")),
    )
    .await
    .expect("Claude call lost its declared deadline");
    assert!(start.elapsed() >= Duration::from_millis(20));
    assert_eq!(
        result["result"]["content"][0]["text"],
        "tool_deadline_exceeded: echo"
    );
    test_support::assert_stopped(&carrier).await;
}

#[tokio::test]
async fn shutdown_cancels_an_active_claude_call() {
    let owners = Arc::new(Owners::default());
    owners.insert("known", "head");
    let carrier = ControlledCarrier::new(None, Reply::Pending);
    let server = McpServer::bind(catalog(), owners, carrier.clone(), Duration::ZERO)
        .await
        .unwrap();
    let socket = TcpStream::connect(server.front.address()).await.unwrap();
    let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(socket))
        .await
        .unwrap();
    let connection = tokio::spawn(connection);
    let request = post(&server, "tools/call", call("known", "pending"));
    let request = tokio::spawn(async move { sender.send_request(request).await });
    tokio::time::timeout(Duration::from_secs(1), carrier.started.notified())
        .await
        .unwrap();
    server.shutdown().await;
    assert!(tokio::time::timeout(Duration::from_secs(1), request)
        .await
        .unwrap()
        .unwrap()
        .is_err());
    connection.abort();
    test_support::assert_stopped(&carrier).await;
}
