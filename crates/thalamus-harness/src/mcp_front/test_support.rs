//! Socket-level assertions reused against each adapter's actual listener.

use super::*;
use std::sync::atomic::AtomicBool;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

pub enum Reply {
    Panic,
    OwnerDown,
    Pending,
    EchoAfter(Duration),
}

/// A controlled owner for deadline, panic-isolation and cancellation assertions.
pub struct ControlledCarrier {
    pub budget: Option<Duration>,
    pub reply: Reply,
    pub stopped: Arc<AtomicBool>,
    pub started: tokio::sync::Notify,
}
impl ControlledCarrier {
    pub fn new(budget: Option<Duration>, reply: Reply) -> Arc<Self> {
        Arc::new(Self {
            budget,
            reply,
            stopped: Arc::default(),
            started: tokio::sync::Notify::new(),
        })
    }
}
struct Stopped(Arc<AtomicBool>);
impl Drop for Stopped {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}
#[async_trait]
impl ToolCarrier for ControlledCarrier {
    fn call_deadline(&self, _: &str, _: &Value) -> Option<Duration> {
        self.budget
    }
    async fn execute(
        &self,
        _: AgentRef,
        _: &str,
        _: &str,
        args: Value,
    ) -> Result<Value, ToolError> {
        let _stopped = Stopped(self.stopped.clone());
        self.started.notify_one();
        match self.reply {
            Reply::Panic => panic!("synthetic owner crash"),
            Reply::OwnerDown => Err(ToolError {
                code: OWNER_UNAVAILABLE.into(),
                message: "owner process exited".into(),
            }),
            Reply::Pending => std::future::pending().await,
            Reply::EchoAfter(delay) => {
                tokio::time::sleep(delay).await;
                Ok(json!({"echo":args}))
            }
        }
    }
}

pub async fn assert_stopped(carrier: &ControlledCarrier) {
    tokio::time::timeout(Duration::from_secs(1), async {
        while !carrier.stopped.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("scoped carrier future was not cancelled");
}

fn refusal_cases(authorization: &str) -> Vec<(String, usize, u16, &'static str)> {
    [
        ("POST", "/mcp", "Bearer wrong", "", 64 * 1024, 401, "unauthorized"),
        ("POST", "/elsewhere", authorization, "", 64 * 1024, 404, ""),
        ("GET", "/mcp", authorization, "", 64 * 1024, 405, ""),
        ("POST", "/mcp", authorization, "mcp-session-id: unknown\r\n", 64 * 1024, 404, ""),
        ("POST", "/mcp", authorization, "", MAX_BODY_BYTES + 1, 413, ""),
    ].into_iter().map(|(method, path, auth, extra, length, status, body)| {
        (format!("{method} {path} HTTP/1.1\r\nhost: localhost\r\nauthorization: {auth}\r\n{extra}content-length: {length}\r\nconnection: close\r\n\r\n"), length, status, body)
    }).collect()
}

async fn assert_reply(socket: &mut TcpStream, status: u16, body: &str) {
    let mut reply = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), socket.read_to_end(&mut reply))
        .await
        .unwrap()
        .expect("refusal must arrive without a connection reset");
    let reply = String::from_utf8(reply).unwrap();
    assert!(reply.starts_with(&format!("HTTP/1.1 {status} ")), "{reply}");
    let (headers, received) = reply
        .split_once("\r\n\r\n")
        .expect("complete HTTP response");
    assert!(headers.contains(&format!("content-length: {}\r\n", body.len())));
    assert_eq!(received, body);
}

/// Withhold the last upload byte: admission and even oversize refusal must wait for it.
pub async fn refusals_wait_for_upload(address: SocketAddr, authorization: &str) {
    for (headers, length, status, body) in refusal_cases(authorization) {
        let mut socket = TcpStream::connect(address).await.unwrap();
        socket.write_all(headers.as_bytes()).await.unwrap();
        socket.write_all(&vec![b' '; length - 1]).await.unwrap();
        let early =
            tokio::time::timeout(Duration::from_millis(50), socket.read(&mut [0u8; 1])).await;
        assert!(
            early.is_err(),
            "{status}: refused before upload was read: {early:?}"
        );
        socket.write_all(b" ").await.unwrap();
        assert_reply(&mut socket, status, body).await;
    }
}

/// Full uploads plus `Connection: close` exercise macOS's unread-data reset behavior.
pub async fn refusals_survive_full_upload(address: SocketAddr, authorization: &str) {
    for (headers, length, status, body) in refusal_cases(authorization) {
        let mut socket = TcpStream::connect(address).await.unwrap();
        let mut upload = headers.into_bytes();
        upload.resize(upload.len() + length, b' ');
        socket
            .write_all(&upload)
            .await
            .expect("upload must not be reset before a refusal");
        assert_reply(&mut socket, status, body).await;
    }
}

/// An incomplete upload cannot keep either an authenticated or refused socket open forever.
pub async fn incomplete_uploads_are_bounded(address: SocketAddr, authorization: &str) {
    for (auth, status, body) in [
        (authorization, 408, ""),
        ("Bearer wrong", 401, "unauthorized"),
    ] {
        let mut socket = TcpStream::connect(address).await.unwrap();
        socket.write_all(format!("POST /mcp HTTP/1.1\r\nhost: localhost\r\nauthorization: {auth}\r\ncontent-length: 100\r\nconnection: close\r\n\r\n").as_bytes()).await.unwrap();
        let start = Instant::now();
        assert_reply(&mut socket, status, body).await;
        assert!(start.elapsed() >= BODY_READ_DEADLINE);
        assert!(start.elapsed() < BODY_READ_DEADLINE + Duration::from_secs(2));
    }
}
