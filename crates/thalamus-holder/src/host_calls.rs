//! The holder's side of host calls: the host's own control listener, which only the holder
//! knows how to reach and authenticate to, and the host's event stream, which only the
//! holder follows.
//!
//! The host announces its loopback HTTP listener on its stdout (a line holding
//! `http://127.0.0.1:<port>`), which the holder reads from a pipe it owns and then copies to
//! the host's log. The holder makes the password the host accepts and hands it to the host
//! in its environment, so no module instance ever holds it.

use bytes::Bytes;
use http_body_util::combinators::UnsyncBoxBody;
use http_body_util::{BodyExt, Empty, Full, Limited};
use hyper::header;
use serde_json::Value;
use std::time::Duration;

/// How long a call waits for the host to announce its listener after the holder started it.
pub(crate) const ANNOUNCE_WITHIN: Duration = Duration::from_secs(60);

/// How long a finite read or a mutation may take before the holder gives up on its answer.
/// A mutation given up on is `unknown`: it may have taken effect.
#[allow(
    dead_code,
    reason = "Used by the complete-response helper; current calls stream."
)]
pub(crate) const CALL_WITHIN: Duration = Duration::from_secs(60);

/// The largest answer the holder takes from its host for one call.
#[allow(
    dead_code,
    reason = "Used by the complete-response helper; current calls stream."
)]
pub(crate) const ANSWER_BYTES: usize = 32 << 20;

/// How long the host's event stream may stay silent before the holder takes the connection
/// for dead and connects again, reporting a break. OpenCode 2.2.3 sends a `: heartbeat`
/// comment on an idle stream about every 15 s, so a live connection is never this quiet; a
/// half-open one is (the machine slept, or a stalled host kept the socket open).
pub(crate) const EVENTS_IDLE: Duration = Duration::from_secs(180);

/// How the holder reaches its host, as the launch spec says.
#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct ControlSpec {
    /// The user name of the host's Basic authorization.
    pub username: String,
    /// The environment variable the host reads its password from.
    pub password_variable: String,
    /// The path of the host's event stream (server-sent events), when it has one.
    #[serde(default)]
    pub events_path: Option<String>,
}

/// Why a call to the host failed.
#[derive(Debug)]
pub(crate) enum CallError {
    /// The request never reached the host: it had no effect.
    NotSent(String),
    /// The request may have reached the host, and its answer is lost.
    Lost(String),
}

impl std::fmt::Display for CallError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotSent(why) => write!(f, "not sent: {why}"),
            Self::Lost(why) => write!(f, "sent, answer lost: {why}"),
        }
    }
}

type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// Every request body the holder sends its host, boxed, so that one kept connection can
/// carry any read whatever body type its caller had.
type HostBody = UnsyncBoxBody<Bytes, BoxError>;

type Sender = hyper::client::conn::http1::SendRequest<HostBody>;

/// How many reads may have a connection to the host at once, and so how many idle
/// connections the holder keeps for reads. Reads beyond it wait for a connection
/// ([`READ_WAIT`]) rather than each opening one: 201 reads opened at once in the same
/// millisecond all failed against the host, likely past its listen queue (macOS allows
/// 128 waiting connections by default). 16 stays far below that with mutations and the
/// event stream on top; it is four times the 4 reads at a time of one long session's
/// replay; and a loopback read takes milliseconds, so 200 reads queued behind it finish
/// within a fraction of a second. Every read connection fits in the pool, so none is
/// closed for want of room.
pub(crate) const READ_CONNECTIONS: usize = 16;

/// How long a read waits for one of the [`READ_CONNECTIONS`] before it is refused as not
/// sent. Reads finish in milliseconds, so a read waits this long only when that many reads
/// are stuck on the host; the module's own read budgets are 10 s and more, so the refusal
/// reaches it, naming the cause, before its budget runs out.
pub(crate) const READ_WAIT: Duration = Duration::from_secs(5);

/// How long an idle connection is kept for the next read. OpenCode 2.2.3 answers with
/// `Keep-Alive: timeout=5` and closes an idle connection about 6 s after its last answer
/// (measured on the Linux build); a read sent on a connection the host is closing at that
/// moment fails. Kept connections are never used past this, and are closed between this
/// and one and a half times this after their last answer, well before the host's 5 s.
pub(crate) const IDLE_FOR: Duration = Duration::from_secs(2);

/// How long a kept connection may take to be ready for its next request. hyper marks it
/// ready a moment after the previous answer's last byte; one that isn't by then is closed.
const READY_WITHIN: Duration = Duration::from_millis(500);

/// The task that drives one connection to the host. Dropping it aborts the task, and with
/// it the socket closes.
struct Driver(tokio::task::JoinHandle<()>);

impl Drop for Driver {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// A call's hold on its connection to the host. Ends the connection when dropped or
/// aborted, so a cancelled call closes its socket and the host sees the caller gone. The
/// one exception is [`Connection::release`], for a read whose answer was read to its end:
/// that connection goes back to the holder's pool for the next read.
pub(crate) struct Connection {
    /// A task that lives as long as the call does, so the proxy can end the call from
    /// elsewhere ([`Connection::abort_handle`]) and tell a finished call from a running one.
    /// Aborting it closes the connection, unless the call released it first.
    call: tokio::task::JoinHandle<()>,
    /// The connection while this call owns it: taken by whichever comes first, the release
    /// (which pools it) or the call's end (which closes it), so the two can't both have it.
    driver: std::sync::Arc<std::sync::Mutex<Option<Driver>>>,
    /// Where a read's connection goes back to; `None` for a call whose connection is
    /// never reused (a mutation, a read with a body, the event stream).
    reuse: Option<(Sender, std::sync::Arc<Pool>)>,
    /// A read's place among the [`READ_CONNECTIONS`], given up when the call ends (after
    /// a released connection is back in the pool, so a read waiting for a place finds it).
    read_place: Option<tokio::sync::OwnedSemaphorePermit>,
}

/// Closes the connection it watches when dropped, unless the call released it first.
struct CloseOnDrop(std::sync::Arc<std::sync::Mutex<Option<Driver>>>);

impl Drop for CloseOnDrop {
    fn drop(&mut self) {
        drop(self.0.lock().unwrap_or_else(|p| p.into_inner()).take());
    }
}

impl Connection {
    fn new(
        driver: Driver,
        reuse: Option<(Sender, std::sync::Arc<Pool>)>,
        read_place: Option<tokio::sync::OwnedSemaphorePermit>,
    ) -> Self {
        let driver = std::sync::Arc::new(std::sync::Mutex::new(Some(driver)));
        let close = CloseOnDrop(driver.clone());
        let call = tokio::spawn(async move {
            let _close = close;
            std::future::pending::<()>().await;
        });
        Self {
            call,
            driver,
            reuse,
            read_place,
        }
    }

    /// Ends the connection from elsewhere, as dropping it would.
    pub fn abort_handle(&self) -> tokio::task::AbortHandle {
        self.call.abort_handle()
    }

    /// Gives up this read's place among the [`READ_CONNECTIONS`] while the call goes on,
    /// for an answer that may stay open for as long as its caller listens (an event
    /// stream): held, a few such answers would leave no place for any other read. Its
    /// connection is still its own, and closes or goes back to the pool as any other.
    pub fn leave_read_bound(&mut self) {
        self.read_place = None;
    }

    /// Ends the call after its answer was read to its end: a read's connection goes back
    /// to the pool for the next read; any other call's connection closes, as on a drop.
    /// Call this only once the response body has given its last frame: a connection with
    /// unread answer bytes can't carry another request, and closing it is how the host
    /// learns that a caller who left early is gone.
    pub fn release(mut self) {
        let driver = self.driver.lock().unwrap_or_else(|p| p.into_inner()).take();
        self.call.abort();
        if let (Some(driver), Some((sender, pool))) = (driver, self.reuse.take()) {
            pool.put(Idle {
                sender,
                _driver: driver,
                since: std::time::Instant::now(),
            });
        }
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        self.call.abort();
        // Close at once rather than when the aborted task is next scheduled.
        drop(self.driver.lock().unwrap_or_else(|p| p.into_inner()).take());
    }
}

/// An idle connection to the host, kept for the next read.
struct Idle {
    sender: Sender,
    _driver: Driver,
    /// When its last answer was read to the end.
    since: std::time::Instant,
}

impl Idle {
    fn usable(&self) -> bool {
        self.since.elapsed() < IDLE_FOR && !self.sender.is_closed()
    }
}

/// Whether a request is a read (`GET` or `HEAD`), which has no effect on the host.
fn is_read(method: &str) -> bool {
    method == "GET" || method == "HEAD"
}

/// Which connection a request goes on.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Usage {
    /// A connection of its own, never reused, without waiting for a read's place: a
    /// mutation, or the holder's own event stream.
    Own,
    /// A read with a body: it waits for a read's place, then gets a connection of its own.
    Read,
    /// A read with no body: it waits for a read's place, then goes on a kept connection
    /// if one is idle. A read has no effect on the host, so one sent on a connection the
    /// host was closing can be sent again; and with no body, there is nothing to send
    /// again but its head.
    Kept,
}

impl Usage {
    fn of<B: hyper::body::Body>(method: &str, body: &B) -> Self {
        match (is_read(method), body.is_end_stream()) {
            (false, _) => Self::Own,
            (true, false) => Self::Read,
            (true, true) => Self::Kept,
        }
    }
}

fn boxed<B>(body: B) -> HostBody
where
    B: hyper::body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<BoxError>,
{
    body.map_err(Into::into).boxed_unsync()
}

/// The holder's idle connections to its host, newest last, and the places of the reads
/// that may have a connection at once. Only reads use them (see [`HostControl::open`]);
/// an idle connection dropped from here closes.
struct Pool {
    state: std::sync::Mutex<PoolState>,
    reads: std::sync::Arc<tokio::sync::Semaphore>,
}

impl Default for Pool {
    fn default() -> Self {
        Self {
            state: std::sync::Mutex::default(),
            reads: std::sync::Arc::new(tokio::sync::Semaphore::new(READ_CONNECTIONS)),
        }
    }
}

#[derive(Default)]
struct PoolState {
    idle: Vec<Idle>,
    /// Whether a task is closing the connections that stay idle past [`IDLE_FOR`].
    reaping: bool,
}

impl Pool {
    fn state(&self) -> std::sync::MutexGuard<'_, PoolState> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// The newest idle connection that is ready for a request, closing every stale one
    /// met on the way.
    async fn take(&self) -> Option<Idle> {
        loop {
            let mut idle = {
                let mut state = self.state();
                state.idle.retain(Idle::usable);
                state.idle.pop()?
            };
            if let Ok(Ok(())) = tokio::time::timeout(READY_WITHIN, idle.sender.ready()).await {
                return Some(idle);
            }
        }
    }

    /// Keep `idle` for the next read, unless the pool is full, in which case it closes.
    fn put(self: &std::sync::Arc<Self>, idle: Idle) {
        let mut state = self.state();
        state.idle.retain(Idle::usable);
        if state.idle.len() >= READ_CONNECTIONS {
            return;
        }
        state.idle.push(idle);
        if !state.reaping {
            state.reaping = true;
            tokio::spawn(reap(std::sync::Arc::downgrade(self)));
        }
    }
}

/// Close the pool's connections once they are idle past [`IDLE_FOR`], until none is left.
async fn reap(pool: std::sync::Weak<Pool>) {
    loop {
        tokio::time::sleep(IDLE_FOR / 2).await;
        let Some(pool) = pool.upgrade() else { return };
        let mut state = pool.state();
        state.idle.retain(Idle::usable);
        if state.idle.is_empty() {
            state.reaping = false;
            return;
        }
    }
}

/// The host's control listener, once announced, and the authorization it takes.
#[derive(Clone)]
pub(crate) struct HostControl {
    address: tokio::sync::watch::Receiver<Option<String>>,
    authorization: String,
    pool: std::sync::Arc<Pool>,
    #[cfg(all(feature = "test-support", debug_assertions))]
    refuse_prompts: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

impl HostControl {
    /// Follow `output`, the host's stdout, for the listener it announces, copying every line
    /// to `log`, which masks the host's secrets ([`super::host_log`]). Answers the control,
    /// whose calls wait for the announcement, and the thread that copies the output, which
    /// ends when the output does.
    pub fn follow(
        output: impl std::io::Read + Send + 'static,
        log: &super::host_log::HostLog,
        username: &str,
        password: &str,
    ) -> std::io::Result<(Self, std::thread::JoinHandle<()>)> {
        let (announce, address) = tokio::sync::watch::channel(None);
        let copy = log.follow(output, "stdout", move |line| {
            if announce.borrow().is_none() {
                if let Some(found) = announced(&String::from_utf8_lossy(line)) {
                    let _ = announce.send(Some(found));
                }
            }
        })?;
        use base64::Engine;
        let control = Self {
            address,
            authorization: format!(
                "Basic {}",
                base64::engine::general_purpose::STANDARD.encode(format!("{username}:{password}"))
            ),
            pool: std::sync::Arc::default(),
            #[cfg(all(feature = "test-support", debug_assertions))]
            refuse_prompts: std::sync::Arc::default(),
        };
        Ok((control, copy))
    }

    /// A control for a host already listening at `address` (`127.0.0.1:<port>`).
    #[cfg(test)]
    pub(super) fn reaching(address: String) -> Self {
        // A watch keeps its last value for its receivers after its sender is gone.
        let (_, address) = tokio::sync::watch::channel(Some(address));
        Self {
            address,
            authorization: "Basic c3RhbmQtaW46aG9zdA==".into(),
            pool: std::sync::Arc::default(),
            #[cfg(all(feature = "test-support", debug_assertions))]
            refuse_prompts: std::sync::Arc::default(),
        }
    }

    /// The announced port, once the host announced one.
    pub fn port(&self) -> Option<u16> {
        self.address
            .borrow()
            .as_deref()
            .and_then(|address| address.rsplit_once(':'))
            .and_then(|(_, port)| port.parse().ok())
    }

    #[cfg(all(feature = "test-support", debug_assertions))]
    pub(super) fn refuse_prompts_for_test(&self) {
        self.refuse_prompts
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// The announced port, waiting for it up to [`ANNOUNCE_WITHIN`].
    pub async fn announced_port(&self) -> Option<u16> {
        self.address().await.ok()?;
        self.port()
    }

    /// The announced `127.0.0.1:<port>`, waiting for it up to [`ANNOUNCE_WITHIN`].
    async fn address(&self) -> Result<String, CallError> {
        let mut address = self.address.clone();
        let found = tokio::time::timeout(ANNOUNCE_WITHIN, address.wait_for(Option::is_some))
            .await
            .map_err(|_| CallError::NotSent("the host never announced its listener".into()))?
            .map_err(|_| CallError::NotSent("the host's output closed unannounced".into()))?
            .clone();
        Ok(found.unwrap_or_default())
    }

    /// One request with a JSON `body`, if any. `as_read` lets a read take its place among
    /// the reads ([`Self::open`]); the event stream doesn't, as it holds its connection for
    /// as long as the holder runs and would keep that place from every other read.
    async fn send(
        &self,
        method: &str,
        path: &str,
        body: Option<&Value>,
        accept: Option<&str>,
        as_read: bool,
    ) -> Result<(hyper::Response<hyper::body::Incoming>, Connection), CallError> {
        let bytes = match body {
            Some(body) => {
                serde_json::to_vec(body).map_err(|e| CallError::NotSent(e.to_string()))?
            }
            None => Vec::new(),
        };
        let mut headers = Vec::new();
        if body.is_some() {
            headers.push((
                header::CONTENT_TYPE,
                header::HeaderValue::from_static("application/json"),
            ));
        }
        if let Some(accept) = accept {
            let accept = header::HeaderValue::from_str(accept)
                .map_err(|error| CallError::NotSent(error.to_string()))?;
            headers.push((header::ACCEPT, accept));
        }
        let body = Full::new(Bytes::from(bytes));
        let usage = if as_read {
            Usage::of(method, &body)
        } else {
            Usage::Own
        };
        let address = self.address().await?;
        self.exchange(&address, method, path, &headers, boxed(body), usage)
            .await
    }

    /// Send one request to the host with `headers` and `body`, which streams through
    /// unchanged, and answer the response as it arrives, its body still streaming. The
    /// request is authorized with the host's password, which never leaves the holder.
    /// Dropping the returned [`Connection`] ends the call and closes its connection, so the
    /// host sees its caller gone; [`Connection::release`] after the answer's last byte keeps
    /// a read's connection for the next read instead.
    ///
    /// A read (`GET` or `HEAD`) first waits for one of the [`READ_CONNECTIONS`] places
    /// (up to [`READ_WAIT`], else it is refused as not sent). Without a body it then goes
    /// on a kept connection when one is idle, else on a new one that may be kept after it.
    /// Every other request (a mutation, or a read with a body) gets a connection of its
    /// own that is never reused, so whether a mutation was sent is never confused by an
    /// earlier call's connection: it is not sent (`NotSent`) when the connection or its
    /// handshake fails, and its outcome is unknown (`Lost`) once the request may have been
    /// written. Mutations don't wait for a place, so a burst of reads never delays one.
    pub async fn open<B>(
        &self,
        method: &str,
        path: &str,
        headers: &[(header::HeaderName, header::HeaderValue)],
        body: B,
    ) -> Result<(hyper::Response<hyper::body::Incoming>, Connection), CallError>
    where
        B: hyper::body::Body<Data = Bytes> + Send + 'static,
        B::Error: Into<BoxError>,
    {
        let usage = Usage::of(method, &body);
        let address = self.address().await?;
        #[cfg(all(feature = "test-support", debug_assertions))]
        let address = if method == "POST"
            && path.starts_with("/api/session/")
            && path.ends_with("/prompt")
            && self
                .refuse_prompts
                .load(std::sync::atomic::Ordering::SeqCst)
        {
            // Port zero cannot be a listening service. Still use the real connection
            // code: its checked NotSent return, not this switch, is the delivery proof.
            "127.0.0.1:0".to_owned()
        } else {
            address
        };
        self.exchange(&address, method, path, headers, boxed(body), usage)
            .await
    }

    async fn exchange(
        &self,
        address: &str,
        method: &str,
        path: &str,
        headers: &[(header::HeaderName, header::HeaderValue)],
        body: HostBody,
        usage: Usage,
    ) -> Result<(hyper::Response<hyper::body::Incoming>, Connection), CallError> {
        if usage == Usage::Own {
            let request = self.request(address, method, path, headers, body);
            return self.fresh(address, request, None, None).await;
        }
        let place = tokio::time::timeout(READ_WAIT, self.pool.reads.clone().acquire_owned())
            .await
            .map_err(|_| {
                CallError::NotSent(format!(
                    "all {READ_CONNECTIONS} of the holder's read connections to the host \
                     stayed busy for {} s",
                    READ_WAIT.as_secs()
                ))
            })?
            .map_err(|error| CallError::NotSent(error.to_string()))?;
        if usage == Usage::Read {
            let request = self.request(address, method, path, headers, body);
            return self.fresh(address, request, None, Some(place)).await;
        }
        // A kept read has no body to send (`Usage::Kept`), so it can be sent twice.
        let request = || self.request(address, method, path, headers, boxed(Empty::new()));
        if let Some(Idle {
            mut sender,
            _driver: driver,
            ..
        }) = self.pool.take().await
        {
            if let Ok(response) = sender.send_request(request()?).await {
                let reuse = Some((sender, self.pool.clone()));
                return Ok((response, Connection::new(driver, reuse, Some(place))));
            }
            // The host closed this kept connection, most likely as the request went out (it
            // ends idle connections on its own timer). A read changes nothing on the host, so
            // it is sent once more, on a new connection; whatever happens there is final.
        }
        self.fresh(address, request(), Some(self.pool.clone()), Some(place))
            .await
    }

    fn request(
        &self,
        address: &str,
        method: &str,
        path: &str,
        headers: &[(header::HeaderName, header::HeaderValue)],
        body: HostBody,
    ) -> Result<hyper::Request<HostBody>, CallError> {
        let mut request = hyper::Request::builder()
            .method(method)
            .uri(path)
            .header(header::HOST, address)
            .header(header::AUTHORIZATION, &self.authorization);
        for (name, value) in headers {
            request = request.header(name, value);
        }
        request
            .body(body)
            .map_err(|error| CallError::NotSent(error.to_string()))
    }

    /// Send `request` on a new connection, which goes back to `pool` on release when given;
    /// a read holds its `place` among the [`READ_CONNECTIONS`] for as long as the call.
    async fn fresh(
        &self,
        address: &str,
        request: Result<hyper::Request<HostBody>, CallError>,
        pool: Option<std::sync::Arc<Pool>>,
        place: Option<tokio::sync::OwnedSemaphorePermit>,
    ) -> Result<(hyper::Response<hyper::body::Incoming>, Connection), CallError> {
        let request = request?;
        let stream = tokio::net::TcpStream::connect(address)
            .await
            .map_err(|error| CallError::NotSent(error.to_string()))?;
        let (mut sender, connection) = hyper::client::conn::http1::Builder::new()
            .max_buf_size(super::limits::HTTP_BUFFER_BYTES)
            .handshake::<_, HostBody>(hyper_util::rt::TokioIo::new(stream))
            .await
            .map_err(|error| CallError::NotSent(error.to_string()))?;
        let driver = Driver(tokio::spawn(async move {
            let _ = connection.await;
        }));
        // From here the request may have reached the host: a failure is a lost answer.
        let response = sender
            .send_request(request)
            .await
            .map_err(|error| CallError::Lost(error.to_string()))?;
        let reuse = pool.map(|pool| (sender, pool));
        Ok((response, Connection::new(driver, reuse, place)))
    }

    /// One call: its status and its answer, as JSON when it parses, else as text.
    #[allow(
        dead_code,
        reason = "Current host calls stream their responses instead."
    )]
    pub async fn call(
        &self,
        method: &str,
        path: &str,
        body: Option<&Value>,
    ) -> Result<(u16, Value), CallError> {
        let work = async {
            let (response, connection) = self.send(method, path, body, None, true).await?;
            let status = response.status().as_u16();
            let bytes = Limited::new(response.into_body(), ANSWER_BYTES)
                .collect()
                .await
                .map_err(|error| CallError::Lost(error.to_string()))?
                .to_bytes();
            // The answer was read to its end: a read's connection can serve the next read.
            connection.release();
            let answer = serde_json::from_slice(&bytes)
                .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into_owned()));
            Ok((status, answer))
        };
        tokio::time::timeout(CALL_WITHIN, work)
            .await
            .unwrap_or_else(|_| Err(CallError::Lost("no answer in time".into())))
    }

    /// Follow the host's event stream at `path` for as long as the holder runs, handing
    /// each event's data to `event`, and `None` for every break in the stream: events the
    /// host sent while the holder wasn't reading are lost, so whoever reads past the break
    /// must read the host's state in full.
    pub async fn follow_events(&self, path: &str, mut event: impl FnMut(Option<String>)) {
        let mut catch_up = false;
        loop {
            // Headers can stall too, before there is a body to apply the idle bound to.
            match tokio::time::timeout(
                EVENTS_IDLE,
                self.send("GET", path, None, Some("text/event-stream"), false),
            )
            .await
            {
                Ok(Ok((response, _connection))) if response.status().is_success() => {
                    if catch_up {
                        event(None);
                    }
                    catch_up = true;
                    let mut body = response.into_body();
                    let mut lines = Lines::default();
                    let mut data = EventData::default();
                    // A stream that stays silent past the idle bound is taken for dead.
                    while let Ok(Some(frame)) =
                        tokio::time::timeout(EVENTS_IDLE, body.frame()).await
                    {
                        let Ok(frame) = frame else { break };
                        let Ok(chunk) = frame.into_data() else {
                            continue;
                        };
                        lines.feed(&chunk, |line| {
                            data.line(line, EVENT_PARSE_BYTES, &mut event);
                            true
                        });
                    }
                }
                // Even the first subscription may have missed events while it stalled.
                Err(_) => catch_up = true,
                Ok(_) => {}
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
}

/// Events below this ceiling can still be checked for a session-scoped catch-up at
/// the smaller forwarding limit. Beyond it, parsing must not retain an unfinished body.
const EVENT_PARSE_BYTES: usize = 64 << 20;

#[derive(Default)]
struct EventData {
    data: String,
    has_data: bool,
    discarded: bool,
}

impl EventData {
    fn line(
        &mut self,
        line: Result<&[u8], usize>,
        cap: usize,
        event: &mut impl FnMut(Option<String>),
    ) {
        let line = match line {
            Ok(line) => line.strip_suffix(b"\r").unwrap_or(line),
            Err(bytes) => {
                self.overflow(bytes, event);
                return;
            }
        };
        if line.is_empty() {
            if !self.discarded && self.has_data {
                event(Some(std::mem::take(&mut self.data)));
            }
            *self = Self::default();
        } else if !self.discarded {
            if let Some(value) = line.strip_prefix(b"data:") {
                let value = value.strip_prefix(b" ").unwrap_or(value);
                let bytes = self.data.len() + usize::from(self.has_data) + value.len();
                if bytes > cap {
                    self.overflow(bytes, event);
                } else if let Ok(value) = std::str::from_utf8(value) {
                    if self.has_data {
                        self.data.push('\n');
                    }
                    self.data.push_str(value);
                    self.has_data = true;
                } else {
                    self.overflow(bytes, event);
                }
            }
        }
    }

    fn overflow(&mut self, bytes: usize, event: &mut impl FnMut(Option<String>)) {
        if !self.discarded {
            log_line!("WARN holder_sse_global_catch_up: discarded event at {bytes} bytes");
            self.data = String::new();
            self.discarded = true;
            event(None);
        }
    }
}

/// Search each chunk once. Only an unfinished line is carried to the next chunk.
#[derive(Default)]
struct Lines {
    /// The start of a line whose end hasn't arrived yet.
    pending: Vec<u8>,
    discarding_line: bool,
    /// For tests: the bytes searched and the bytes moved within the buffer so far.
    #[cfg(test)]
    work: usize,
}

impl Lines {
    fn feed(&mut self, bytes: &[u8], line: impl FnMut(Result<&[u8], usize>) -> bool) -> bool {
        self.feed_limit(bytes, EVENT_PARSE_BYTES, line)
    }

    fn feed_limit(
        &mut self,
        bytes: &[u8],
        cap: usize,
        mut line: impl FnMut(Result<&[u8], usize>) -> bool,
    ) -> bool {
        for part in bytes.split_inclusive(|byte| *byte == b'\n') {
            #[cfg(test)]
            {
                self.work += part.len();
            }
            let ended = part.ends_with(b"\n");
            if self.discarding_line {
                self.discarding_line = !ended;
                continue;
            }
            let part = part.strip_suffix(b"\n").unwrap_or(part);
            let bytes = self.pending.len() + part.len();
            if bytes > cap {
                self.pending = Vec::new();
                self.discarding_line = !ended;
                if !line(Err(bytes)) {
                    return false;
                }
            } else if ended && self.pending.is_empty() {
                if !line(Ok(part)) {
                    return false;
                }
            } else {
                self.pending.extend_from_slice(part);
                if ended {
                    let more = line(Ok(&self.pending));
                    self.pending.clear();
                    if !more {
                        return false;
                    }
                }
            }
        }
        true
    }
}

/// The `127.0.0.1:<port>` a host's output line announces, if it announces one.
fn announced(line: &str) -> Option<String> {
    let at = line.find("http://127.0.0.1:")? + "http://".len();
    let rest = &line[at..];
    let port_at = "127.0.0.1:".len();
    let digits: String = rest[port_at..]
        .chars()
        .take_while(char::is_ascii_digit)
        .collect();
    let port: u16 = digits.parse().ok().filter(|port| *port != 0)?;
    Some(format!("127.0.0.1:{port}"))
}

#[cfg(test)]
mod tests {
    use super::{EventData, Lines};

    #[tokio::test]
    async fn a_subscription_stalled_before_headers_reconnects_with_a_gap() {
        use super::{HostControl, EVENTS_IDLE};
        use std::time::Duration;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::{TcpListener, TcpStream};

        async fn subscription(listener: &TcpListener) -> TcpStream {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                request.push(socket.read_u8().await.unwrap());
            }
            assert!(request.starts_with(b"GET /api/event HTTP/1.1\r\n"));
            socket
        }

        async fn publish(mut socket: TcpStream) {
            socket
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\ndata: ok\n\n")
                .await
                .unwrap();
        }

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let control = HostControl::reaching(listener.local_addr().unwrap().to_string());
        let (send, mut events) = tokio::sync::mpsc::unbounded_channel();
        let follow = tokio::spawn(async move {
            control
                .follow_events("/api/event", |event| send.send(event).unwrap())
                .await;
        });
        publish(subscription(&listener).await).await;
        assert_eq!(events.recv().await, Some(Some("ok".into())));

        let mut stalled = subscription(&listener).await;
        tokio::time::pause();
        tokio::time::advance(EVENTS_IDLE).await;
        tokio::time::resume();
        let next = tokio::time::timeout(Duration::from_secs(3), subscription(&listener))
            .await
            .expect("a silent subscription must not block the next connection");
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(3), stalled.read(&mut [0]))
                .await
                .expect("the old connection must close")
                .unwrap(),
            0
        );
        publish(next).await;
        assert_eq!(events.recv().await, Some(None));
        assert_eq!(events.recv().await, Some(Some("ok".into())));
        follow.abort();
    }

    /// One long event arriving in many small pieces, and many short events arriving in
    /// one piece, each cost work in proportion to their bytes: each byte is searched for a
    /// line end once, and the lines a piece completes leave the buffer together. Lines
    /// split across pieces come out whole, and a handler that stops is handed nothing more.
    #[test]
    fn splitting_the_event_stream_into_lines_costs_each_byte_once() {
        let long = format!("data: {{\"text\":\"{}\"}}\n", "x".repeat(1 << 20));
        let mut lines = Lines::default();
        let mut seen = Vec::new();
        for piece in long.as_bytes().chunks(1024) {
            assert!(lines.feed(piece, |line| {
                seen.push(line.unwrap().len());
                true
            }));
        }
        assert_eq!(seen, [long.len() - 1]);
        assert!(
            lines.work <= 2 * long.len(),
            "{} bytes of work for one line of {} bytes in 1 KB pieces",
            lines.work,
            long.len()
        );

        let short: String = (0..4000)
            .map(|n| format!("data: {{\"n\":{n}}}\n"))
            .collect();
        let mut lines = Lines::default();
        let mut count = 0;
        assert!(lines.feed(short.as_bytes(), |_| {
            count += 1;
            true
        }));
        assert_eq!(count, 4000);
        assert!(
            lines.work <= 2 * short.len(),
            "{} bytes of work for 4,000 lines of {} bytes in one piece",
            lines.work,
            short.len()
        );

        let mut lines = Lines::default();
        let mut got: Vec<String> = Vec::new();
        let mut take = |line: Result<&[u8], usize>| {
            let line = line.unwrap();
            got.push(String::from_utf8(line.to_vec()).unwrap());
            line != b"stop"
        };
        assert!(lines.feed(b"data: a", &mut take));
        assert!(lines.feed(b"b\ndata: c\nda", &mut take));
        assert!(lines.feed(b"ta: d\n", &mut take));
        assert!(!lines.feed(b"x\nstop\nnever\n", &mut take));
        assert_eq!(got, ["data: ab", "data: c", "data: d", "x", "stop"]);
    }

    #[test]
    fn event_stream_overflow_signals_one_gap_and_resynchronizes() {
        let mut lines = Lines::default();
        let mut data = EventData::default();
        let mut seen = Vec::new();
        for chunk in [
            b"data: 1234567".as_slice(),
            b"8901234",
            b"ignored\n\ndata: 123456789\n",
            b"data: 123456789\n\ndata: ok\n\n",
        ] {
            lines.feed_limit(chunk, 16, |line| {
                data.line(line, 16, &mut |event| seen.push(event));
                true
            });
            assert!(lines.pending.len() <= 16);
            assert!(data.data.len() <= 16);
        }
        assert_eq!(seen, [None, None, Some("ok".into())]);
    }

    #[test]
    fn event_stream_does_not_retain_an_unfinished_line_past_the_limit() {
        let mut lines = Lines::default();
        let chunk = vec![b'x'; 1 << 20];
        for _ in 0..65 {
            lines.feed(&chunk, |_| true);
        }
        assert!(
            lines.pending.len() <= 64 << 20,
            "unfinished line exceeded the cap"
        );
    }

    #[test]
    fn a_listener_is_read_from_the_hosts_announcement() {
        assert_eq!(
            super::announced("opencode server listening on http://127.0.0.1:41234\n"),
            Some("127.0.0.1:41234".into())
        );
        assert_eq!(
            super::announced("listening on http://127.0.0.1:41234/"),
            Some("127.0.0.1:41234".into())
        );
        assert_eq!(super::announced("listening on http://127.0.0.1:0"), None);
        assert_eq!(super::announced("listening on http://10.0.0.1:80"), None);
        assert_eq!(super::announced("starting"), None);
    }
}
