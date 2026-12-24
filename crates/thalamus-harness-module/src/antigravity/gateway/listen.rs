//! The gateway's connections: how many it serves, and what happens to one too many.
//!
//! Any program on the computer can connect, so a connection counts against the chats' places
//! only once a request on it has shown a live launch key. Until then it holds one of a few
//! places of its own, and not for long. The listener never stops accepting: a connection
//! without a place is told so, since one left in the system's queue would hang without a word.

use std::convert::Infallible;
use std::io::Write as _;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use http_body_util::BodyExt;
use hyper::body::Incoming;
use hyper::header::CONNECTION;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::{TokioIo, TokioTimer};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{watch, OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinSet;

use super::{authenticate, json_response, refused, Body, Refusal, State};

/// The connections of hosted chats served at once. One is held for as long as its request is,
/// also while the request waits for an account.
pub(super) const MAX_CONNECTIONS: usize = 256;
/// The connections served that haven't shown a live launch key yet.
pub(super) const MAX_UNPROVEN: usize = 32;
/// The connections without a place that are read and refused at once. One more is closed with
/// the answer written straight away.
const MAX_REFUSING: usize = 32;
/// How long a connection may take to show a key, or to be refused.
pub(super) const FIRST_REQUEST_WITHIN: Duration = Duration::from_secs(5);
/// How long the headers of a later request may take to arrive, and how long a kept connection
/// may stay unused.
const HEAD_WITHIN: Duration = Duration::from_secs(30);

const BUSY: &str = "the gateway has no free connection";
const BUSY_NOW: &[u8] =
    b"HTTP/1.1 503 Service Unavailable\r\nConnection: close\r\nContent-Length: 0\r\n\r\n";

/// The place a connection holds.
struct Place {
    served: Arc<Semaphore>,
    held: Mutex<OwnedSemaphorePermit>,
    proven: watch::Sender<bool>,
}

impl Place {
    /// Give the connection, whose request has shown a live key, a place among the chats'.
    /// Answers whether it has one.
    fn prove(&self) -> bool {
        if *self.proven.borrow() {
            return true;
        }
        let Ok(place) = self.served.clone().try_acquire_owned() else {
            return false;
        };
        *self.held.lock().unwrap_or_else(|p| p.into_inner()) = place;
        self.proven.send_replace(true);
        true
    }
}

pub(super) async fn accept(tcp: TcpListener, state: Arc<State>) {
    let served = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    let unproven = Arc::new(Semaphore::new(MAX_UNPROVEN));
    let refusing = Arc::new(Semaphore::new(MAX_REFUSING));
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            _ = connections.join_next(), if !connections.is_empty() => {},
            accepted = tcp.accept() => {
                let (stream, peer) = match accepted {
                    Ok(accepted) => accepted,
                    Err(error) => {
                        tracing::warn!(target: "antigravity", %error, "the gateway could not accept a connection");
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        continue;
                    }
                };
                if !peer.ip().is_loopback() {
                    continue;
                }
                if let Ok(held) = unproven.clone().try_acquire_owned() {
                    let place = Place {
                        served: served.clone(),
                        held: Mutex::new(held),
                        proven: watch::Sender::new(false),
                    };
                    connections.spawn(serve(stream, state.clone(), place));
                } else if let Ok(held) = refusing.clone().try_acquire_owned() {
                    connections.spawn(refuse(stream, held));
                } else if let Ok(mut stream) = stream.into_std() {
                    // The socket is still nonblocking: nobody waits for this peer.
                    let _ = stream.write_all(BUSY_NOW);
                }
            }
        }
    }
}

fn http() -> hyper::server::conn::http1::Builder {
    let mut http = hyper::server::conn::http1::Builder::new();
    http.timer(TokioTimer::new())
        .header_read_timeout(HEAD_WITHIN);
    http
}

/// Serve `stream` for as long as it goes on once it has shown a key, and briefly before.
async fn serve(stream: TcpStream, state: Arc<State>, place: Place) {
    let place = Arc::new(place);
    let mut proven = place.proven.subscribe();
    let service = hyper::service::service_fn(move |request| {
        let (state, place) = (state.clone(), place.clone());
        async move { Ok::<_, Infallible>(answer(&state, &place, request).await) }
    });
    let connection = http().serve_connection(TokioIo::new(stream), service);
    tokio::pin!(connection);
    tokio::select! {
        _ = &mut connection => return,
        shown = tokio::time::timeout(FIRST_REQUEST_WITHIN, proven.wait_for(|proven| *proven)) => {
            if shown.is_err() {
                return;
            }
        }
    }
    let _ = connection.await;
}

async fn answer(state: &Arc<State>, place: &Place, request: Request<Incoming>) -> Response<Body> {
    match authenticate(&state.sessions, &request) {
        Ok(registration) if place.prove() => {
            super::handle(state.clone(), registration, request).await
        }
        Ok(registration) => {
            tracing::warn!(target: "antigravity", session = %registration.session.session_ref,
                limit = MAX_CONNECTIONS, "the gateway refused a chat's request: every connection is taken");
            busy(request).await
        }
        Err(refusal) => refused(request.uri().path(), refusal),
    }
}

/// Tell a connection without a place that there is none.
async fn refuse(stream: TcpStream, _held: OwnedSemaphorePermit) {
    let service =
        hyper::service::service_fn(
            |request| async move { Ok::<_, Infallible>(busy(request).await) },
        );
    let connection = http().serve_connection(TokioIo::new(stream), service);
    let _ = tokio::time::timeout(FIRST_REQUEST_WITHIN, connection).await;
}

/// The answer that every place is taken. The request is read first: a socket closed with
/// unread data loses the answer on macOS.
async fn busy(request: Request<Incoming>) -> Response<Body> {
    let mut body = request.into_body();
    let read = async { while let Some(Ok(_)) = body.frame().await {} };
    let _ = tokio::time::timeout(FIRST_REQUEST_WITHIN / 2, read).await;
    let refusal = Refusal::new(StatusCode::SERVICE_UNAVAILABLE, "UNAVAILABLE", BUSY);
    let mut response = json_response(refusal.status, refusal.body());
    response
        .headers_mut()
        .insert(CONNECTION, "close".parse().expect("valid header value"));
    response
}
