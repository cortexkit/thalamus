use super::*;
use serde_json::{json, Value};
use subc_client_rs::{CloseRouteOptions, ConsumerOptions, RouteHandle};
use subc_protocol::{Flags, Frame, FrameType};
use subc_transport::{
    authenticate_server, generate_daemon_id, generate_key, read_frame, write_frame, ConnectionInfo,
    Endpoint, SCHEMA_VERSION,
};
use tokio::net::{TcpListener, TcpStream};

async fn received(peer: &mut TcpStream) -> Frame {
    tokio::time::timeout(Duration::from_secs(2), read_frame(peer))
        .await
        .expect("the SDK sent no frame")
        .unwrap()
        .expect("the SDK closed the connection")
}

async fn reply(peer: &mut TcpStream, request: &Frame, ty: FrameType, body: Value) {
    let frame = Frame::build(
        ty,
        Flags(0),
        request.header.channel,
        request.header.epoch,
        request.header.corr,
        serde_json::to_vec(&body).unwrap(),
    )
    .unwrap();
    write_frame(peer, &frame).await.unwrap();
}

/// A real SDK consumer and an authenticated loopback daemon, with one accepted route.
/// Errors below come from the public API, not copies of the SDK's private error sources.
async fn opened() -> (SubcConsumer, RouteHandle, TcpStream, tempfile::TempDir) {
    tokio::time::timeout(Duration::from_secs(5), open_inner())
        .await
        .expect("the loopback SDK route did not open")
}

async fn open_inner() -> (SubcConsumer, RouteHandle, TcpStream, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let info = ConnectionInfo {
        schema: SCHEMA_VERSION,
        wire_version: None,
        endpoints: vec![Endpoint {
            host: "127.0.0.1".into(),
            port: listener.local_addr().unwrap().port(),
        }],
        key: generate_key().unwrap(),
        daemon_id: generate_daemon_id().unwrap(),
        pid: std::process::id(),
        daemon_ver: "0.39.0".into(),
    };
    let file = dir.path().join("connection.json");
    std::fs::write(&file, serde_json::to_vec(&info).unwrap()).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    let accept = async {
        let (mut peer, _) = listener.accept().await.unwrap();
        authenticate_server(
            &mut peer,
            &info.key,
            &info.daemon_id,
            &info.daemon_ver,
            Duration::from_secs(60),
        )
        .await
        .unwrap();
        peer
    };
    let (consumer, mut peer) = tokio::join!(
        SubcConsumer::connect(&file, ConsumerOptions::default()),
        accept
    );
    let consumer = consumer.unwrap();
    let accept_route = async {
        let request = loop {
            let request = received(&mut peer).await;
            let body: Value = serde_json::from_slice(&request.body).unwrap();
            if body["op"] != "server.describe" {
                break request;
            }
            reply(
                &mut peer,
                &request,
                FrameType::Response,
                json!({"op":"server.describe","protocol_ver":2,"subc_ops":["route.open"],
                    "capabilities":[],"connected_clients":1}),
            )
            .await;
        };
        assert_eq!(request.header.channel, 0);
        assert_eq!(
            serde_json::from_slice::<Value>(&request.body).unwrap()["op"],
            "route.open"
        );
        reply(
            &mut peer,
            &request,
            FrameType::Response,
            json!({"op": "route.open", "route_channel": 7, "route_epoch": 1}),
        )
        .await;
    };
    let (handle, ()) = tokio::join!(
        consumer.open_route(
            RouteTarget::ToolProvider {
                module_id: "magic-context".into()
            },
            BindIdentity::new("pi", "delivery-proof"),
            CallOptions::default()
        ),
        accept_route
    );
    (consumer, handle.unwrap(), peer, dir)
}

#[tokio::test]
async fn a_request_never_written_is_away_with_sdk_delivery_proof() {
    let (consumer, handle, mut peer, _dir) = opened().await;
    let error = consumer
        .request(
            &handle,
            b"setup".to_vec(),
            CallOptions {
                timeout: Duration::ZERO,
                ..CallOptions::default()
            },
        )
        .await
        .unwrap_err();
    assert!(
        matches!(&error, subc_client_rs::CallError::NotSent(_)),
        "{error:?}"
    );
    assert_eq!(error.never_forwarded(), Some(true));
    assert!(
        tokio::time::timeout(Duration::from_millis(10), read_frame(&mut peer))
            .await
            .is_err(),
        "the SDK wrote a request it declared unsent"
    );
    consumer.close().await;
    assert!(matches!(call_error(error), CallError::DaemonUnavailable(_)));
}

#[tokio::test]
async fn a_locally_retired_request_handle_is_away_without_writing() {
    let (consumer, handle, _peer, _dir) = opened().await;
    consumer
        .close_handle(
            &handle,
            CloseRouteOptions {
                drain: false,
                ..CloseRouteOptions::default()
            },
        )
        .await
        .unwrap();
    let error = consumer
        .request(&handle, b"setup".to_vec(), CallOptions::default())
        .await
        .unwrap_err();
    assert!(
        matches!(&error, subc_client_rs::CallError::StaleRouteHandle(_)),
        "{error:?}"
    );
    consumer.close().await;
    assert!(matches!(call_error(error), CallError::DaemonUnavailable(_)));
}

async fn request_error(code: &str) -> subc_client_rs::CallError {
    let (consumer, handle, mut peer, _dir) = opened().await;
    let answer = async {
        let request = received(&mut peer).await;
        assert_eq!(request.header.channel, handle.channel);
        reply(
            &mut peer,
            &request,
            FrameType::Error,
            json!({"code": code, "message": "refused", "detail": {"reason": "test"}}),
        )
        .await;
    };
    let (error, ()) = tokio::join!(
        consumer.request(&handle, b"setup".to_vec(), CallOptions::default()),
        answer
    );
    consumer.close().await;
    error.unwrap_err()
}

#[tokio::test]
async fn a_request_provider_refusal_and_route_error_codes_stay_refused() {
    for code in [
        "unknown_preset",
        "module_reloading",
        "unknown_channel",
        "stale_route_epoch",
    ] {
        let error = request_error(code).await;
        if code == "stale_route_epoch" {
            assert!(error.is_route_dead(), "{error:?}");
        }
        assert!(
            matches!(call_error(error), CallError::Refused(body)
            if body.code == code && body.detail == Some(json!({"reason": "test"}))),
            "did not preserve the refusal for {code}"
        );
    }
}

#[tokio::test]
async fn a_request_with_an_unknown_outcome_stays_failed() {
    let (consumer, handle, mut peer, _dir) = opened().await;
    let disconnect = async {
        let request = received(&mut peer).await;
        assert_eq!(request.header.channel, handle.channel);
        drop(peer);
    };
    let (error, ()) = tokio::join!(
        consumer.request(&handle, b"setup".to_vec(), CallOptions::default()),
        disconnect
    );
    let error = error.unwrap_err();
    assert!(
        matches!(&error, subc_client_rs::CallError::OutcomeUnknown(_)),
        "{error:?}"
    );
    consumer.close().await;
    assert!(matches!(call_error(error), CallError::Failed(_)));
}

#[tokio::test]
async fn not_sent_without_delivery_proof_stays_failed() {
    let (consumer, _handle, mut peer, _dir) = opened().await;
    // The raw request API returns response bytes without decoding them. A public
    // control API can produce the SDK's private invalid-response NotSent source.
    let invalid_answer = async {
        let request = received(&mut peer).await;
        reply(&mut peer, &request, FrameType::StreamEnd, Value::Null).await;
    };
    let (error, ()) = tokio::join!(consumer.describe_connection(), invalid_answer);
    let error = error.unwrap_err();
    assert!(
        matches!(&error, subc_client_rs::CallError::NotSent(_)),
        "{error:?}"
    );
    assert_eq!(error.never_forwarded(), Some(false));
    consumer.close().await;
    assert!(matches!(call_error(error), CallError::Failed(_)));
}
