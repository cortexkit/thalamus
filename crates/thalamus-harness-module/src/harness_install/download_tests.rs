use std::fs::File;

use sha2::{Digest, Sha256};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};

use super::*;

/// Answer one request with `body`, naming `length` when given, into `file`.
async fn download(
    body: &'static [u8],
    length: Option<usize>,
    file: File,
    sha256: &str,
    size: Option<u64>,
) -> (Result<File>, u64) {
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/file", server.local_addr().unwrap());
    let serve = async move {
        let (mut socket, _) = server.accept().await.unwrap();
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            request.push(socket.read_u8().await.unwrap());
        }
        let length = length.map_or(String::new(), |n| format!("Content-Length: {n}\r\n"));
        let head = format!("HTTP/1.1 200 OK\r\nConnection: close\r\n{length}\r\n");
        // The reader may refuse the answer and hang up before it is written.
        let _ = socket.write_all(head.as_bytes()).await;
        let _ = socket.write_all(body).await;
    };
    let mut received = 0;
    let uri = download::loopback_uri(&url).unwrap();
    let read = download::verified(uri, file, sha256, size, |progress| {
        received = progress.received_bytes;
    });
    let (result, ()) = tokio::join!(read, serve);
    (result, received)
}

fn sha256(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

/// The error of a download onto a disk that is full, as the system reports one.
pub(crate) async fn disk_full() -> InstallError {
    let full = File::options().write(true).open("/dev/full").unwrap();
    let digest = sha256(b"body");
    download(b"body", Some(4), full, &digest, None)
        .await
        .0
        .unwrap_err()
}

#[tokio::test]
async fn a_download_names_why_it_failed_from_where_it_did() {
    let file = || tempfile::tempfile().unwrap();
    let digest = sha256(b"body");
    let cause = |result: (Result<File>, u64)| result.0.unwrap_err().cause;
    assert!(download(b"body", Some(4), file(), &digest, Some(4))
        .await
        .0
        .is_ok());
    assert_eq!(
        cause(download(b"body", Some(4), file(), &sha256(b"other"), None).await),
        FailureCause::ChecksumMismatch
    );
    // The connection ends before the announced length.
    assert_eq!(
        cause(download(b"body", Some(9), file(), &digest, None).await),
        FailureCause::DownloadFailed
    );
    assert_eq!(disk_full().await.cause, FailureCause::DiskFull);
}

/// With a size in the list, a body that goes on past it is refused there, whether the
/// server says how long it is or not. The digest is right, so only the size can refuse it.
#[tokio::test]
async fn a_body_longer_than_the_list_says_is_refused() {
    let digest = sha256(b"body");
    let file = || tempfile::tempfile().unwrap();
    let (announced, received) = download(b"body", Some(4), file(), &digest, Some(3)).await;
    let error = announced.unwrap_err();
    assert_eq!(error.cause, FailureCause::ChecksumMismatch);
    assert!(error.reason.contains("longer than the size"), "{error}");
    assert_eq!(
        received, 0,
        "an announced length is refused before the body"
    );
    let (silent, _) = download(b"body", None, file(), &digest, Some(3)).await;
    assert_eq!(silent.unwrap_err().cause, FailureCause::ChecksumMismatch);
}
