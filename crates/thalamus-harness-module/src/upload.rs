//! One request to a model provider, its upload and the wait for the head of its answer.
//!
//! A long chat is many megabytes, and a model can think for minutes before it says anything.
//! So the time that the provider has starts when the request is on its way in full, and the
//! upload itself only has to go on moving.

use std::convert::Infallible;
use std::pin::Pin;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use hyper::body::{Body as HttpBody, Frame, Incoming, SizeHint};
use hyper::{Request, Response};
use hyper_util::client::legacy::{connect::Connect, Client, Error};
use tokio::sync::Notify;
use tokio::time::Instant;

/// How much of the request is handed to the connection at a time.
const PIECE: usize = 64 * 1024;

#[derive(Clone, Copy)]
pub(crate) struct Patience {
    pub connect: Duration,
    /// How long an upload may go without a byte leaving.
    pub stall: Duration,
    /// From the end of the upload to the head of the answer.
    pub answer: Duration,
    /// When the request is given up in any case.
    pub until: Option<Instant>,
}

/// How far a request came.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum Reached {
    /// The provider got nothing of it.
    Nothing,
    /// It got some of the request.
    Some,
    /// The whole request was on its way.
    All,
}

/// A request that ended without the head of an answer.
pub(crate) struct Ended {
    pub reached: Reached,
    /// `None` when nothing went wrong, but the wait was over.
    pub error: Option<Error>,
}

/// How far the wall clock may run ahead of the monotonic one before the connections kept so far
/// are forgotten.
const SLEPT_MS: u64 = 30_000;

/// A client that keeps its connections, but none across a sleep of the computer. The server
/// closed those meanwhile, and on macOS and Linux the pool measures how long one was idle by a
/// clock that stands still during the sleep. So the first request after it would go out on a
/// dead connection, and wait there until it is given up.
pub(crate) struct Awake<C> {
    build: Box<dyn Fn() -> Client<C, Upload> + Send + Sync>,
    began: std::time::Instant,
    /// The client, and how far the wall clock was ahead of `began` when it was built.
    kept: Mutex<(Client<C, Upload>, i64)>,
}

impl<C: Clone> Awake<C> {
    pub(crate) fn new(build: impl Fn() -> Client<C, Upload> + Send + Sync + 'static) -> Self {
        let began = std::time::Instant::now();
        Self {
            kept: Mutex::new((build(), ahead_of(began))),
            build: Box::new(build),
            began,
        }
    }

    pub(crate) fn client(&self) -> Client<C, Upload> {
        self.client_at(ahead_of(self.began))
    }

    fn client_at(&self, ahead: i64) -> Client<C, Upload> {
        let mut kept = self.kept.lock().unwrap_or_else(|p| p.into_inner());
        // A clock that somebody set looks the same, and costs one new connection.
        if kept.1.abs_diff(ahead) >= SLEPT_MS {
            *kept = ((self.build)(), ahead);
        }
        kept.0.clone()
    }
}

/// How many milliseconds more the wall clock shows than have passed since `began`.
fn ahead_of(began: std::time::Instant) -> i64 {
    let passed = began.elapsed().as_millis() as i64;
    (crate::now().0 as i64).saturating_sub(passed)
}

/// How far a request has come, also for whoever drops the wait for its answer.
#[derive(Default)]
pub(crate) struct Progress {
    at: AtomicU8,
    moved: Notify,
}

impl Progress {
    pub(crate) fn reached(&self) -> Reached {
        match self.at.load(Ordering::Acquire) {
            0 => Reached::Nothing,
            1 => Reached::Some,
            _ => Reached::All,
        }
    }
}

/// The request's body, which tells how much of it the connection has taken.
pub(crate) struct Upload {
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
            Reached::All
        } else {
            Reached::Some
        };
        self.progress.at.store(at as u8, Ordering::Release);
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

/// Send `request` with `body` and wait for the head of its answer. Whatever isn't answered in
/// time is cancelled by closing its connection. `progress`, a new one for each request, tells
/// how far it came.
pub(crate) async fn send<C: Connect + Clone + Send + Sync + 'static>(
    client: &Client<C, Upload>,
    request: Request<()>,
    body: Bytes,
    patience: &Patience,
    progress: &Arc<Progress>,
) -> Result<Response<Incoming>, Ended> {
    let request = request.map(|()| Upload {
        left: body,
        progress: progress.clone(),
    });
    let answer = client.request(request);
    tokio::pin!(answer);
    loop {
        let limit = match progress.reached() {
            Reached::Nothing => patience.connect,
            Reached::Some => patience.stall,
            Reached::All => patience.answer,
        };
        let at = Instant::now() + limit;
        let error = tokio::select! {
            biased;
            answer = &mut answer => match answer {
                Ok(response) => return Ok(response),
                Err(error) => Some(error),
            },
            () = progress.moved.notified() => continue,
            () = tokio::time::sleep_until(patience.until.map_or(at, |until| at.min(until))) => None,
        };
        return Err(Ended {
            reached: progress.reached(),
            error,
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hyper_util::{client::legacy::connect::HttpConnector, rt::TokioExecutor};
    use std::sync::atomic::AtomicUsize;

    #[test]
    fn kept_connections_are_forgotten_only_after_the_computer_slept() {
        let built = Arc::new(AtomicUsize::new(0));
        let count = built.clone();
        let awake = Awake::new(move || {
            count.fetch_add(1, Ordering::SeqCst);
            Client::builder(TokioExecutor::new()).build(HttpConnector::new())
        });
        let ahead = awake.kept.lock().unwrap().1;
        for (later, clients) in [
            (0, 1),
            (SLEPT_MS as i64 - 1, 1),
            (3_600_000, 2),
            (3_600_000, 2),
            // Somebody set the clock back.
            (0, 3),
        ] {
            awake.client_at(ahead + later);
            assert_eq!(built.load(Ordering::SeqCst), clients, "{later}");
        }
        awake.client();
        assert_eq!(
            built.load(Ordering::SeqCst),
            3,
            "no time passed by either clock"
        );
    }
}
