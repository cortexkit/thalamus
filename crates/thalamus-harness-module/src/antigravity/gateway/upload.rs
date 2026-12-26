//! One request to Google and the ways it ends without an answer.

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use hyper::body::Incoming;
use hyper::{Request, Response, StatusCode};
use hyper_util::client::legacy::{connect::Connect, Client};

use super::Refusal;
use crate::upload::{Ended, Reached};
pub(super) use crate::upload::{Patience, Progress, Upload};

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

pub(super) const PATIENCE: Patience = Patience {
    connect: Duration::from_secs(30),
    stall: Duration::from_secs(60),
    answer: ANSWER,
    until: None,
};

/// Send `request` with `body` and wait for the head of its answer. A refusal's code says how
/// far it came: [`UNREACHABLE`], [`BROKEN`] or [`SILENT`]. Whatever isn't answered in time is
/// cancelled by closing its connection.
pub(super) async fn send<C: Connect + Clone + Send + Sync + 'static>(
    client: &Client<C, Upload>,
    request: Request<()>,
    body: Bytes,
    patience: &Patience,
    progress: &Arc<Progress>,
) -> Result<Response<Incoming>, Refusal> {
    let sent = crate::upload::send(client, request, body, patience, progress).await;
    let Ended { reached, error } = match sent {
        Ok(response) => return Ok(response),
        Err(ended) => ended,
    };
    if let Some(error) = &error {
        tracing::warn!(target: "antigravity", %error, "a request to Google got no answer");
    }
    Err(match (reached, error) {
        (Reached::Nothing, error) => {
            let fault = error.as_ref().and_then(|error| {
                let fault = crate::upstream_tls::connection_fault(error)?;
                Some((fault, crate::upstream_tls::proxy_words(error)))
            });
            fault.map_or_else(unreachable_host, |(fault, why)| faulty(fault, why))
        }
        (Reached::All, None) => silent(),
        _ => Refusal::new(
            StatusCode::BAD_GATEWAY,
            BROKEN,
            "The connection to Google broke before it answered.",
        ),
    })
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
        until: None,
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
        let progress = Arc::default();
        let body = vec![b'x'; size].into();
        let sent = send(&client, request, body, &PATIENCE, &progress);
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
        let body = Bytes::from_static(b"{}");
        let sent = send(&client, request, body, &PATIENCE, &Arc::default()).await;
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
        let body = Bytes::from_static(b"x");
        let sent = send(&client, request, body, &PATIENCE, &Arc::default()).await;
        let refusal = sent.unwrap_err();
        assert_eq!(refusal.code, UNREACHABLE);
        assert!(!was_sent(&refusal));
    }
}
