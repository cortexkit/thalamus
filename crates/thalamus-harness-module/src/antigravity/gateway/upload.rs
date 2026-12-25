//! One request to Google and the wait for the first byte of its answer.
//!
//! A long chat is many megabytes, and a model can think for minutes before it says anything.
//! So the time Google has starts when the request is on its way in full, and the upload itself
//! only has to go on moving.

use std::convert::Infallible;
use std::pin::Pin;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use hyper::body::{Body as HttpBody, Frame, Incoming, SizeHint};
use hyper::{Request, Response, StatusCode};
use hyper_util::client::legacy::{connect::Connect, Client};
use tokio::sync::Notify;

use super::Refusal;

/// How much of the request is handed to the connection at a time.
const PIECE: usize = 64 * 1024;

/// The codes of the four ways a request ends without an answer.
///
/// No connection: Google got nothing of the request.
pub(super) const UNREACHABLE: &str = "UNREACHABLE";
/// No connection either, and the next try ends the same way: the certificate didn't pass, or the
/// proxy said no.
pub(super) const NO_WAY: &str = "NO_WAY";
/// The connection broke or stopped moving after some of the request was sent.
pub(super) const BROKEN: &str = "CONNECTION_BROKEN";
/// Google got the whole request and never began to answer.
pub(super) const SILENT: &str = "NO_ANSWER";

/// How long Google may take from the end of the upload to the first byte of its answer: what
/// OpenCode 2 is set to give it.
pub(super) const ANSWER: Duration = Duration::from_secs(660);

#[derive(Clone, Copy)]
pub(super) struct Patience {
    pub connect: Duration,
    /// How long an upload may go without a byte leaving.
    pub stall: Duration,
    /// From the end of the upload to the first byte of the answer.
    pub answer: Duration,
}

impl Default for Patience {
    fn default() -> Self {
        Self {
            connect: Duration::from_secs(30),
            stall: Duration::from_secs(60),
            answer: ANSWER,
        }
    }
}

const CONNECTING: u8 = 0;
const UPLOADING: u8 = 1;
const UPLOADED: u8 = 2;

#[derive(Default)]
struct Progress {
    at: AtomicU8,
    moved: Notify,
}

/// The request's body, which tells how much of it the connection has taken.
pub(super) struct Upload {
    left: Bytes,
    progress: Arc<Progress>,
}

impl HttpBody for Upload {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        if self.left.is_empty() {
            return Poll::Ready(None);
        }
        let length = self.left.len().min(PIECE);
        let piece = self.left.split_to(length);
        let at = if self.left.is_empty() {
            UPLOADED
        } else {
            UPLOADING
        };
        self.progress.at.store(at, Ordering::Release);
        self.progress.moved.notify_one();
        Poll::Ready(Some(Ok(Frame::data(piece))))
    }

    fn is_end_stream(&self) -> bool {
        self.left.is_empty()
    }

    fn size_hint(&self) -> SizeHint {
        SizeHint::with_exact(self.left.len() as u64)
    }
}

/// Send `request` with `body` and wait for the head of its answer. A refusal's code says how
/// far it came: [`UNREACHABLE`], [`BROKEN`] or [`SILENT`]. Whatever isn't answered in time is
/// cancelled by closing its connection.
pub(super) async fn send<C: Connect + Clone + Send + Sync + 'static>(
    client: &Client<C, Upload>,
    request: Request<()>,
    body: Bytes,
    patience: &Patience,
) -> Result<Response<Incoming>, Refusal> {
    let progress = Arc::new(Progress::default());
    let request = request.map(|()| Upload {
        left: body,
        progress: progress.clone(),
    });
    let answer = client.request(request);
    tokio::pin!(answer);
    loop {
        let at = progress.at.load(Ordering::Acquire);
        let limit = match at {
            CONNECTING => patience.connect,
            UPLOADING => patience.stall,
            _ => patience.answer,
        };
        let error = tokio::select! {
            biased;
            answer = &mut answer => match answer {
                Ok(response) => return Ok(response),
                Err(error) => Some(error),
            },
            () = progress.moved.notified() => continue,
            () = tokio::time::sleep(limit) => None,
        };
        if let Some(error) = &error {
            tracing::warn!(target: "antigravity", %error, "a request to Google got no answer");
        }
        return Err(match (progress.at.load(Ordering::Acquire), error) {
            (CONNECTING, error) => {
                let fault = error.as_ref().and_then(|error| {
                    let fault = crate::upstream_tls::connection_fault(error)?;
                    Some((fault, crate::upstream_tls::proxy_words(error)))
                });
                fault.map_or_else(unreachable_host, |(fault, why)| faulty(fault, why))
            }
            (UPLOADED, None) => silent(),
            _ => Refusal::new(
                StatusCode::BAD_GATEWAY,
                BROKEN,
                "The connection to Google broke before it answered.",
            ),
        });
    }
}

pub(super) fn silent() -> Refusal {
    Refusal::new(
        StatusCode::GATEWAY_TIMEOUT,
        SILENT,
        "Google took the request and didn't begin to answer in time.",
    )
}

pub(super) fn unreachable_host() -> Refusal {
    Refusal::new(
        StatusCode::BAD_GATEWAY,
        UNREACHABLE,
        "Google couldn't be reached. Check this computer's internet connection.",
    )
}

/// Google's certificate, or whatever answered in its place, didn't pass, or the computer's proxy
/// led nowhere, as `proxy` says in its own words.
pub(super) fn faulty(fault: crate::runner::connection::Fault, proxy: Option<String>) -> Refusal {
    use crate::runner::connection::Fault;
    let message = match fault {
        Fault::Untrusted => {
            "The connection to Google ended because this computer doesn't trust the certificate \
             it got. Usually an antivirus program or a company network inspects connections."
        }
        Fault::Expired => {
            "The connection to Google ended because the certificate isn't valid at this \
             computer's date and time. Check the clock."
        }
        Fault::WrongHost => {
            "The connection to Google ended because another server answered. A Wi-Fi that wants \
             a sign-in first does that."
        }
        Fault::ProxyUnreachable | Fault::ProxyRefused | Fault::ProxyWantsSignIn => {
            "The proxy of this computer didn't connect to Google."
        }
    };
    let message = proxy.map_or_else(
        || message.to_owned(),
        |proxy| format!("Google couldn't be reached. {proxy}"),
    );
    let code = if fault.is_permanent() {
        NO_WAY
    } else {
        UNREACHABLE
    };
    let error = fault.run_error(message.clone());
    Refusal::new(StatusCode::BAD_GATEWAY, code, message).ending_run(error)
}

/// Whether another of Google's hosts may still answer the request that ended with `refusal`: this
/// one couldn't be reached, or the proxy doesn't let anybody through to it.
pub(super) fn is_about_this_host(refusal: &Refusal) -> bool {
    use crate::runner::connection::Fault;
    let refused = Fault::ProxyRefused.code();
    let error = refusal.run_error.as_ref();
    refusal.code == UNREACHABLE || error.is_some_and(|error| error.provider_code == refused)
}

/// What a request ends with that wasn't sent, because the question before it ended with
/// `refusal`. How far that question came doesn't matter then, only why it found no connection.
pub(super) fn before_the_request(refusal: Refusal) -> Refusal {
    if [UNREACHABLE, NO_WAY].contains(&refusal.code) {
        refusal
    } else {
        unreachable_host()
    }
}

/// Whether Google can have worked on a request that ended with `refusal`.
pub(super) fn was_sent(refusal: &Refusal) -> bool {
    [BROKEN, SILENT].contains(&refusal.code)
}

#[cfg(test)]
mod tests {
    use super::*;
    use hyper_util::client::legacy::connect::HttpConnector;
    use hyper_util::rt::TokioExecutor;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    const PATIENCE: Patience = Patience {
        connect: Duration::from_secs(2),
        stall: Duration::from_secs(2),
        answer: Duration::from_secs(5),
    };

    /// Send `size` bytes to a server that does with its connection what `serve` does.
    async fn ask<F>(size: usize, serve: impl FnOnce(TcpStream) -> F) -> Result<u16, &'static str>
    where
        F: std::future::Future<Output = ()> + Send + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let client = Client::builder(TokioExecutor::new()).build(HttpConnector::new());
        let request = Request::post(format!("http://{address}/"))
            .body(())
            .unwrap();
        let sent = send(&client, request, vec![b'x'; size].into(), &PATIENCE);
        let accepted = async {
            let (socket, _) = listener.accept().await.unwrap();
            tokio::spawn(serve(socket));
        };
        let (sent, ()) = tokio::join!(sent, accepted);
        sent.map(|response| response.status().as_u16())
            .map_err(|refusal| refusal.code)
    }

    #[tokio::test]
    async fn a_certificate_nobody_signed_ends_the_run_at_once_with_the_contracts_code() {
        let address = crate::upstream_tls::tests::untrusted_server().await;
        let connector = crate::upstream_tls::connector().unwrap();
        let client = Client::builder(TokioExecutor::new()).build(connector);
        let request = Request::post(format!("https://localhost:{}/", address.port()))
            .body(())
            .unwrap();
        let sent = send(&client, request, Bytes::from_static(b"{}"), &PATIENCE).await;
        let refusal = sent.expect_err("the certificate must not pass");
        assert_eq!(refusal.code, NO_WAY);
        assert!(!was_sent(&refusal));
        assert!(super::super::provider_error::NoAnswer::of(&refusal).is_none());
        let error = refusal.error();
        assert_eq!(error.class, "permanent");
        assert_eq!(error.provider_code, "tls_untrusted");
    }

    async fn read(socket: &mut TcpStream, mut left: usize, pause: Duration) {
        let mut piece = vec![0; 256 * 1024];
        while left > 0 {
            let read = socket.read(&mut piece).await.unwrap();
            assert!(read > 0, "the request ended early");
            left = left.saturating_sub(read);
            tokio::time::sleep(pause).await;
        }
    }

    const OK: &[u8] = b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n";
    const LARGE: usize = 24 * 1024 * 1024;

    /// The upload takes longer than any of the limits, and the answer comes later than an
    /// upload may stand still.
    #[tokio::test]
    async fn a_slow_upload_that_moves_and_a_late_first_byte_are_waited_for() {
        let started = std::time::Instant::now();
        let answer = ask(LARGE, |mut socket| async move {
            read(&mut socket, LARGE, Duration::from_millis(60)).await;
            tokio::time::sleep(Duration::from_secs(3)).await;
            socket.write_all(OK).await.unwrap();
            // The request's head counted as body above, so its last bytes are still unread.
            // Closing now would reset the connection, and Windows then drops the answer.
            let mut rest = [0; 4096];
            while socket.read(&mut rest).await.is_ok_and(|read| read > 0) {}
        });
        assert_eq!(answer.await, Ok(200));
        assert!(started.elapsed() > PATIENCE.answer);
    }

    #[tokio::test]
    async fn what_ends_without_an_answer_says_how_far_it_came() {
        let silent = ask(10, |socket| async move {
            tokio::time::sleep(Duration::from_secs(30)).await;
            drop(socket);
        });
        assert_eq!(silent.await, Err(SILENT));
        let stalled = ask(LARGE, |socket| async move {
            tokio::time::sleep(Duration::from_secs(30)).await;
            drop(socket);
        });
        assert_eq!(stalled.await, Err(BROKEN));
        let broken = ask(10, |mut socket| async move {
            read(&mut socket, 10, Duration::ZERO).await;
        });
        assert_eq!(broken.await, Err(BROKEN));

        let closed = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = closed.local_addr().unwrap();
        drop(closed);
        let client = Client::builder(TokioExecutor::new()).build(HttpConnector::new());
        let request = Request::post(format!("http://{address}/"))
            .body(())
            .unwrap();
        let refusal = send(&client, request, Bytes::from_static(b"x"), &PATIENCE)
            .await
            .unwrap_err();
        assert_eq!(refusal.code, UNREACHABLE);
        assert!(!was_sent(&refusal));
    }
}
