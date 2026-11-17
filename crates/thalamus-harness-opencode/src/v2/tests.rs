use super::*;
use crate::http::{holder_headers, HolderEndpoint, Mutation};
use http_body_util::{BodyExt, Full};
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use std::convert::Infallible;

#[tokio::test]
async fn plugin_loader_listing_reads_the_exact_location_through_the_holder() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let listing = json!({"location":{"directory":"/head/a b"}, "data":[
        {"id":"thalamus", "source":{"type":"local","path":"/loader"}, "state":{"status":"active"}},
        {"source":{"type":"local","path":"/loader"}, "state":{"status":"failed","error":"bad"}}
    ]});
    let expected = listing.clone();
    let (sent, received) = tokio::sync::oneshot::channel();
    let sent = std::sync::Arc::new(std::sync::Mutex::new(Some(sent)));
    let server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        hyper::server::conn::http1::Builder::new()
            .serve_connection(
                TokioIo::new(socket),
                service_fn(move |request: hyper::Request<hyper::body::Incoming>| {
                    sent.lock()
                        .unwrap()
                        .take()
                        .unwrap()
                        .send((request.method().to_string(), request.uri().to_string()))
                        .unwrap();
                    let body = listing.to_string();
                    async move {
                        Ok::<_, Infallible>(
                            hyper::Response::builder()
                                .header(hyper::header::CONTENT_TYPE, "application/json")
                                .body(Full::new(bytes::Bytes::from(body)))
                                .unwrap(),
                        )
                    }
                }),
            )
            .await
            .unwrap();
    });
    let client = Client::through_holder(HolderEndpoint {
        base_url: format!("http://{address}"),
        token: "test".into(),
        generation: Some(2),
    })
    .unwrap();
    assert_eq!(client.plugins("/head/a b").await.unwrap(), expected);
    assert_eq!(
        received.await.unwrap(),
        (
            "GET".into(),
            "/api/plugin?location[directory]=%2Fhead%2Fa%20b".into()
        )
    );
    server.abort();
}

#[tokio::test]
async fn a_fork_session_is_rooted_in_the_heads_explicit_location() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (sent, received) = tokio::sync::oneshot::channel();
    let sent = std::sync::Arc::new(std::sync::Mutex::new(Some(sent)));
    let server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        hyper::server::conn::http1::Builder::new()
            .serve_connection(
                TokioIo::new(socket),
                service_fn(move |request: hyper::Request<hyper::body::Incoming>| {
                    let sent = sent.clone();
                    async move {
                        assert_eq!(request.method(), "POST");
                        assert_eq!(request.uri().path(), "/api/session");
                        let body = request.into_body().collect().await.unwrap().to_bytes();
                        sent.lock()
                            .unwrap()
                            .take()
                            .unwrap()
                            .send(serde_json::from_slice::<Value>(&body).unwrap())
                            .unwrap();
                        Ok::<_, Infallible>(
                            hyper::Response::builder()
                                .header(hyper::header::CONTENT_TYPE, "application/json")
                                .body(Full::new(bytes::Bytes::from_static(
                                    br#"{"data":{"id":"ses_fork"}}"#,
                                )))
                                .unwrap(),
                        )
                    }
                }),
            )
            .await
            .unwrap();
    });
    let client = Client::new(ServerEndpoint {
        base_url: format!("http://{address}"),
        password: "test-secret".into(),
    })
    .unwrap();
    let model = json!({"providerID": "probe", "id": "probe"});
    client
        .create_child_session("ses_fork", "/head/location", model.clone())
        .await
        .unwrap();
    // A parentID would cause 2.3.0 to report the fork's answer into the head.
    assert_eq!(
        received.await.unwrap(),
        json!({
            "id": "ses_fork", "location": {"directory": "/head/location"}, "model": model,
        })
    );
    server.abort();
}

#[test]
fn only_session_import_gets_the_whole_history_mutation_budget() {
    assert_eq!(
        Mutation::for_request("POST", Mutation::IMPORT_PATH).budget(),
        Duration::from_secs(300)
    );
    assert_eq!(
        Mutation::for_request("POST", &format!("{}?directory=work", Mutation::IMPORT_PATH))
            .budget(),
        Duration::from_secs(300)
    );
    for (method, path) in [
        ("GET", Mutation::IMPORT_PATH),
        ("POST", "/api/session/s/prompt"),
        ("POST", "/api/session/s/compact"),
        ("DELETE", "/api/session/s"),
        ("POST", "/api/experimental/session/import-other"),
    ] {
        assert_eq!(
            Mutation::for_request(method, path).budget(),
            Duration::from_secs(60)
        );
    }
}

/// The holder grant, not the server password, admits a restore, and its input reaches the
/// holder byte-for-byte even when the stored object's key order is not alphabetical.
#[tokio::test]
async fn session_import_keeps_raw_json_and_holder_mutation_headers() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let body = br#"{"messages":[{"input":{"z":1,"a":2}}]}"#.to_vec();
    let expected = body.clone();
    let (sent, received) = tokio::sync::oneshot::channel();
    let sent = std::sync::Arc::new(std::sync::Mutex::new(Some(sent)));
    let server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        hyper::server::conn::http1::Builder::new()
            .serve_connection(
                TokioIo::new(socket),
                service_fn(move |request: hyper::Request<hyper::body::Incoming>| {
                    let sent = sent.clone();
                    let expected = expected.clone();
                    async move {
                        assert_eq!(request.method(), "POST");
                        assert_eq!(request.uri().path(), Mutation::IMPORT_PATH);
                        assert_eq!(
                            request.headers()[hyper::header::AUTHORIZATION],
                            "Bearer instance-token"
                        );
                        assert_eq!(request.headers()[holder_headers::GENERATION], "17");
                        assert!(!request.headers()[holder_headers::OP].is_empty());
                        assert_eq!(
                            request.into_body().collect().await.unwrap().to_bytes(),
                            expected
                        );
                        sent.lock().unwrap().take().unwrap().send(()).unwrap();
                        Ok::<_, Infallible>(
                            hyper::Response::builder()
                                .header(hyper::header::CONTENT_TYPE, "application/json")
                                .body(Full::new(bytes::Bytes::from_static(
                                    br#"{"data":{"id":"restored"}}"#,
                                )))
                                .unwrap(),
                        )
                    }
                }),
            )
            .await
            .unwrap();
    });
    let client = Client::through_holder(HolderEndpoint {
        base_url: format!("http://{address}"),
        token: "instance-token".into(),
        generation: Some(17),
    })
    .unwrap();
    assert_eq!(
        client.session_import(body).await.unwrap(),
        serde_json::json!({"id": "restored"})
    );
    received.await.unwrap();
    server.abort();
}
