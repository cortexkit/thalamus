use super::*;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpStream,
};

async fn open(rig: &Rig) -> BufReader<TcpStream> {
    BufReader::new(TcpStream::connect(rig.gateway.address).await.unwrap())
}

async fn read_headers(socket: &mut BufReader<TcpStream>) -> String {
    tokio::time::timeout(Duration::from_secs(2), async {
        let mut response = String::new();
        loop {
            let start = response.len();
            assert_ne!(
                socket.read_line(&mut response).await.unwrap(),
                0,
                "{response}"
            );
            if &response[start..] == "\r\n" {
                return response;
            }
        }
    })
    .await
    .expect("the gateway didn't answer before the upload started")
}

async fn start_upload(rig: &Rig, key: &str, framing: &str) -> (BufReader<TcpStream>, String) {
    let mut socket = open(rig).await;
    socket
        .write_all(
            format!("POST /v1/messages HTTP/1.1\r\nHost: localhost\r\n{SESSION_HEADER}: {SESSION}\r\nx-api-key: {key}\r\n{framing}\r\nExpect: 100-continue\r\n\r\n").as_bytes(),
        )
        .await
        .unwrap();
    let headers = read_headers(&mut socket).await;
    (socket, headers)
}

#[tokio::test]
async fn bad_launch_key_is_refused_without_accepting_the_upload() {
    let rig = rig().await;
    let (mut socket, headers) = start_upload(&rig, "not-this-launch", "Content-Length: 100").await;
    assert!(headers.starts_with("HTTP/1.1 401 "), "{headers}");
    assert!(
        headers
            .to_ascii_lowercase()
            .contains("connection: close\r\n"),
        "{headers}"
    );
    let mut body = String::new();
    tokio::time::timeout(Duration::from_secs(2), socket.read_to_string(&mut body))
        .await
        .expect("the connection did not close")
        .unwrap();
    assert!(body.contains("launch key"), "{body}");
    assert_eq!(rig.received(), 0);
}

#[tokio::test]
async fn fixed_and_chunked_uploads_share_one_byte_budget() {
    let rig = rig().await;
    let key = rig.secret.expose();
    let framing = format!("Content-Length: {}", 64 * 1024 * 1024);
    let (fixed, first) = start_upload(&rig, key, &framing).await;
    assert!(first.starts_with("HTTP/1.1 100 "), "{first}");
    let (chunked, second) = start_upload(&rig, key, "Transfer-Encoding: chunked").await;
    assert!(second.starts_with("HTTP/1.1 100 "), "{second}");
    let (mut refused, third) = start_upload(&rig, key, "Content-Length: 1").await;
    assert!(third.starts_with("HTTP/1.1 503 "), "{third}");
    let mut body = String::new();
    tokio::time::timeout(Duration::from_secs(2), refused.read_to_string(&mut body))
        .await
        .expect("the refused connection did not close")
        .unwrap();
    assert!(body.contains("request_body_budget_exhausted"), "{body}");
    assert_eq!(rig.received(), 0);

    // Once those uploads are abandoned, their reservations must be reclaimed.
    drop((fixed, chunked));
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let response = rig.send_captured(&main_requests()[0], |_| {}).await;
            if response.status != StatusCode::SERVICE_UNAVAILABLE {
                assert_eq!(response.status, StatusCode::OK);
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("abandoned uploads still hold the byte budget");
}

#[tokio::test]
async fn silent_and_partial_headers_release_their_connections() {
    let rig = rig().await;
    let mut silent = open(&rig).await;
    let mut partial = open(&rig).await;
    partial
        .write_all(b"POST /v1/messages HTTP/1.1\r\nHost:")
        .await
        .unwrap();
    let within = Duration::from_secs(12);
    for (name, socket) in [("silent", &mut silent), ("partial", &mut partial)] {
        let mut line = String::new();
        let n = tokio::time::timeout(within, socket.read_line(&mut line))
            .await
            .unwrap_or_else(|_| panic!("{name} client still holds its connection"))
            .unwrap();
        if n != 0 {
            assert!(line.starts_with("HTTP/1.1 408 "), "{name}: {line}");
            let mut rest = Vec::new();
            tokio::time::timeout(within, socket.read_to_end(&mut rest))
                .await
                .expect("408 did not close the connection")
                .unwrap();
        }
    }
}
