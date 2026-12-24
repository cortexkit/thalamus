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
    let source = download::source(Harness::ClaudeCode, &url).unwrap();
    let read = download::verified(source, file, sha256, size, |progress| {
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

/// A program comes only from its publisher's own place, whatever the list says.
#[test]
fn a_program_comes_only_from_its_publisher() {
    let claude = "https://registry.npmjs.org/@anthropic-ai/claude-code-linux-x64/-/claude-code-linux-x64-2.1.357.tgz";
    let google = [
        "https://storage.googleapis.com/antigravity-public/antigravity-cli/1.5.29-1/linux-x64/cli_linux_x64.tar.gz",
        "https://github.com/google-antigravity/antigravity-cli/releases/download/1.6.1/agy_cli_windows_x64.zip",
    ];
    let taken = |harness, url: &str| download::source(harness, url).is_ok();
    assert!(taken(Harness::ClaudeCode, claude));
    assert!(!taken(Harness::Antigravity, claude));
    for url in google {
        assert!(taken(Harness::Antigravity, url), "{url}");
        assert!(!taken(Harness::ClaudeCode, url), "{url}");
    }
    for url in [
        "http://registry.npmjs.org/@anthropic-ai/claude-code/-/claude-code-2.tgz",
        "https://registry.npmjs.org/@anthropic-ai/../left-pad/-/left-pad-1.tgz",
        "https://registry.npmjs.org/@anthropic-ai/%2e%2e/left-pad/-/left-pad-1.tgz",
        "https://registry.npmjs.org/@anthropic-ai//left-pad",
        "https://registry.npmjs.org/@anthropic-ai/a?b",
        "https://registry.npmjs.org/@anthropic-ai/a#b",
        "https://registry.npmjs.org/@anthropic-ai/",
        "https://registry.npmjs.org.example/@anthropic-ai/a",
        "https://somebody@registry.npmjs.org/@anthropic-ai/a",
        "https://registry.npmjs.org:8443/@anthropic-ai/a",
    ] {
        assert!(!taken(Harness::ClaudeCode, url), "{url}");
    }
}

/// GitHub keeps a release's files at another host and sends each request there. The request goes
/// on once, and only to a host that is known for the publisher.
#[tokio::test]
async fn a_download_goes_on_once_to_a_known_host_only() {
    let digest = sha256(b"body");
    let files = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let known: &'static str = Box::leak(files.local_addr().unwrap().to_string().into_boxed_str());
    let hosts: &'static [&'static str] = Box::leak(vec![known].into_boxed_slice());
    let stranger = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let elsewhere = stranger.local_addr().unwrap();
    let ok = "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 4\r\n\r\nbody".to_owned();
    let moved = |to: String| {
        format!("HTTP/1.1 302 Found\r\nConnection: close\r\nLocation: {to}\r\nContent-Length: 0\r\n\r\n")
    };
    for (first, second, taken) in [
        (
            moved(format!("http://{known}/file?signed=1")),
            Some(ok.clone()),
            true,
        ),
        // A second redirect is a refusal, even to the same host.
        (
            moved(format!("http://{known}/file")),
            Some(moved(format!("http://{known}/again"))),
            false,
        ),
        (moved(format!("http://{elsewhere}/file")), None, false),
        (moved(format!("http://somebody@{known}/file")), None, false),
        (moved(format!("https://{known}/file")), None, false),
        (moved("/file".into()), None, false),
    ] {
        let publisher = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/file", publisher.local_addr().unwrap());
        let source = download::Source::sending_to(url.parse().unwrap(), hosts);
        let answer = async |server: &TcpListener, answer: &str| {
            let (mut socket, _) = server.accept().await.unwrap();
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                request.push(socket.read_u8().await.unwrap());
            }
            socket.write_all(answer.as_bytes()).await.unwrap();
        };
        let file = tempfile::tempfile().unwrap();
        let read = download::verified(source, file, &digest, None, |_| ());
        let (result, ()) = tokio::join!(read, async {
            answer(&publisher, &first).await;
            if let Some(second) = &second {
                answer(&files, second).await;
            }
        });
        assert_eq!(result.is_ok(), taken, "{first}");
    }
    use futures_util::FutureExt;
    assert!(stranger.accept().now_or_never().is_none());
    assert!(files.accept().now_or_never().is_none());
}
