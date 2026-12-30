//! Reading the agent's requests, within a bound on the memory they take together.

use std::sync::Arc;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use cortexkit_role_llm_runner::run::RunError;
use http_body_util::BodyExt;
use hyper::body::{Body as HttpBody, Incoming};
use hyper::StatusCode;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use super::Refusal;

const MIB: usize = 1024 * 1024;
const KIB: usize = 1024;

/// The most one request may hold. The agent sends its whole history in each request, so this
/// is as far as a chat grows if its agent never shortens it, which it is made to do much
/// earlier ([`bulky`]).
const MOST: usize = 128 * MIB;
/// What the requests being read and worked on may hold together. One more waits.
const TOGETHER: usize = 256 * MIB;
/// Past this size the agent is told of a nearly full context, so that it writes its own
/// checkpoint and sends no more than what follows it. Under a view that costs the chat nothing:
/// the gateway puts every message back. Without one the model goes on from the agent's summary, so
/// such a chat keeps its photos for as long as a request can hold them.
pub(super) const fn bulky(managed: bool) -> usize {
    if managed {
        12 * MIB
    } else {
        64 * MIB
    }
}
/// How long the agent may take to send the next piece.
const STALL: Duration = Duration::from_secs(30);

#[derive(Clone)]
pub(super) struct Budget {
    room: Arc<Semaphore>,
    most: usize,
}

impl Default for Budget {
    fn default() -> Self {
        Self::new(MOST, TOGETHER)
    }
}

/// A request that was read, with its share of the memory for as long as it is worked on.
pub(super) struct Read {
    pub body: Bytes,
    _share: OwnedSemaphorePermit,
}

fn share(bytes: usize) -> u32 {
    u32::try_from(bytes.div_ceil(KIB)).unwrap_or(u32::MAX)
}

impl Budget {
    fn new(most: usize, together: usize) -> Self {
        Self {
            room: Arc::new(Semaphore::new(together / KIB)),
            most,
        }
    }

    /// Read `body` once there is room for it. A request that doesn't say how long it is takes
    /// the room of the longest until it is read: two half-read ones could otherwise wait for
    /// each other.
    pub(super) async fn read(&self, mut body: Incoming) -> Result<Read, Refusal> {
        let size = body.size_hint().exact();
        let length = match size {
            Some(size) => match usize::try_from(size).ok().filter(|size| *size <= self.most) {
                Some(size) => size,
                None => return Err(self.refuse(body).await),
            },
            None => self.most,
        };
        let mut held = self
            .room
            .clone()
            .acquire_many_owned(share(length))
            .await
            .map_err(|_| Refusal::invalid("the gateway stopped"))?;
        let mut read = BytesMut::with_capacity(size.map_or(0, |_| length));
        loop {
            let frame = tokio::time::timeout(STALL, body.frame())
                .await
                .map_err(|_| {
                    Refusal::new(
                        StatusCode::REQUEST_TIMEOUT,
                        "DEADLINE_EXCEEDED",
                        "request body timed out",
                    )
                })?;
            let Some(frame) = frame else { break };
            let frame = frame.map_err(|_| Refusal::invalid("could not read request body"))?;
            if let Some(data) = frame.data_ref() {
                if read.len() + data.len() > self.most {
                    drop(read);
                    return Err(self.refuse(body).await);
                }
                read.extend_from_slice(data);
            }
        }
        let used = share(read.len()) as usize;
        drop(held.split(held.num_permits().saturating_sub(used)));
        Ok(Read {
            body: read.freeze(),
            _share: held,
        })
    }

    /// Refuse a request that is too long, after taking in what is still on its way, as far as
    /// the longest request goes. A connection closed with bytes unread is reset, and on Windows
    /// the agent then sees a broken connection instead of the refusal.
    async fn refuse(&self, mut body: Incoming) -> Refusal {
        let mut left = self.most;
        let _ = tokio::time::timeout(STALL, async {
            while let Some(Ok(frame)) = body.frame().await {
                left = left.saturating_sub(frame.data_ref().map_or(0, Bytes::len));
                if left == 0 {
                    break;
                }
            }
        })
        .await;
        self.too_large()
    }

    fn too_large(&self) -> Refusal {
        let message = format!(
            "This chat has grown too large to go on: its history is more than {} MB. Start a new chat.",
            self.most / MIB
        );
        let mut error = RunError::new(
            "permanent",
            message.clone(),
            cortexkit_role_llm_runner::errors::provider_codes::PROVIDER_ERROR,
        );
        error.provider_detail_code = Some("request_too_large".into());
        Refusal::new(StatusCode::PAYLOAD_TOO_LARGE, "REQUEST_TOO_LARGE", message).ending_run(error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use http_body_util::{Empty, Full, StreamBody};
    use hyper::body::Frame;
    use hyper::{Request, Response};
    use hyper_util::client::legacy::Client;
    use hyper_util::rt::{TokioExecutor, TokioIo};
    use std::convert::Infallible;
    use tokio::sync::mpsc;

    /// A server that reads each request within `budget` and holds it until it is told to go on.
    async fn serve(budget: Budget, held: mpsc::Sender<usize>, go_on: Arc<Semaphore>) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let (socket, _) = listener.accept().await.unwrap();
                let (budget, held, go_on) = (budget.clone(), held.clone(), go_on.clone());
                tokio::spawn(async move {
                    let service = hyper::service::service_fn(move |request: Request<Incoming>| {
                        let (budget, held, go_on) = (budget.clone(), held.clone(), go_on.clone());
                        async move {
                            let status = match budget.read(request.into_body()).await {
                                Ok(read) => {
                                    held.send(read.body.len()).await.unwrap();
                                    go_on.acquire().await.unwrap().forget();
                                    StatusCode::OK
                                }
                                Err(refusal) => refusal.status,
                            };
                            let mut response = Response::new(Empty::<Bytes>::new());
                            *response.status_mut() = status;
                            Ok::<_, Infallible>(response)
                        }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(socket), service)
                        .await;
                });
            }
        });
        format!("http://{address}/")
    }

    fn post(url: &str, bytes: usize, tells: bool) -> tokio::task::JoinHandle<StatusCode> {
        let request = Request::post(url);
        let body = Bytes::from(vec![b'x'; bytes]);
        let body = if tells {
            Full::new(body).boxed()
        } else {
            let frames = futures_util::stream::iter([Ok::<_, Infallible>(Frame::data(body))]);
            BodyExt::boxed(StreamBody::new(frames))
        };
        let request = request.body(body).unwrap();
        tokio::spawn(async move {
            let client = Client::builder(TokioExecutor::new()).build_http();
            client.request(request).await.unwrap().status()
        })
    }

    #[tokio::test]
    async fn a_request_without_room_waits_and_a_short_one_gives_back_what_it_did_not_use() {
        let (held, mut worked_on) = mpsc::channel(8);
        let go_on = Arc::new(Semaphore::new(0));
        let url = serve(Budget::new(100 * KIB, 200 * KIB), held, go_on.clone()).await;
        // It doesn't say its length, so it takes 100 KiB first and then keeps the 1 KiB it needs.
        let first = post(&url, KIB, false);
        assert_eq!(worked_on.recv().await, Some(KIB));
        let second = post(&url, 100 * KIB, true);
        assert_eq!(worked_on.recv().await, Some(100 * KIB));
        let third = post(&url, 100 * KIB, true);
        tokio::time::timeout(Duration::from_millis(300), worked_on.recv())
            .await
            .expect_err("a request was read without room for it");
        go_on.add_permits(2);
        assert_eq!(worked_on.recv().await, Some(100 * KIB));
        go_on.add_permits(1);
        for request in [first, second, third] {
            assert_eq!(request.await.unwrap(), StatusCode::OK);
        }
    }

    #[tokio::test]
    async fn a_request_past_the_limit_is_refused_whether_it_says_its_length_or_not() {
        let (held, _worked_on) = mpsc::channel(8);
        let budget = Budget::new(100 * KIB, 200 * KIB);
        let refusal = budget.too_large();
        let error = refusal.run_error.unwrap();
        assert_eq!(error.class, "permanent");
        assert!(error.message.contains("Start a new chat"), "{error:?}");
        let url = serve(budget.clone(), held, Arc::new(Semaphore::new(0))).await;
        for tells in [true, false] {
            let status = post(&url, 101 * KIB, tells).await.unwrap();
            assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
        }
        assert_eq!(budget.room.available_permits(), 200, "room was kept");
    }

    #[tokio::test]
    async fn a_refused_request_is_taken_in_to_its_end_so_that_its_sender_gets_the_answer() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let (held, _worked_on) = mpsc::channel(8);
        let budget = Budget::new(100 * KIB, 200 * KIB);
        let url = serve(budget, held, Arc::new(Semaphore::new(0))).await;
        let address = url.trim_start_matches("http://").trim_end_matches('/');
        let mut socket = tokio::net::TcpStream::connect(address).await.unwrap();
        let head = format!(
            "POST / HTTP/1.1\r\nhost: {address}\r\nconnection: close\r\ncontent-length: {}\r\n\r\n",
            101 * KIB
        );
        socket.write_all(head.as_bytes()).await.unwrap();
        // The length alone refuses it, long before its last piece is on its way.
        for piece in 0..101 {
            tokio::time::sleep(Duration::from_millis(5)).await;
            let sent = socket.write_all(&[b'x'; KIB]).await;
            assert!(sent.is_ok(), "closed at piece {piece}: {sent:?}");
        }
        let mut answer = String::new();
        socket.read_to_string(&mut answer).await.unwrap();
        assert!(answer.starts_with("HTTP/1.1 413 "), "{answer}");
    }
}
