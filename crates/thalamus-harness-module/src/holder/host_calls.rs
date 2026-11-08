//! The holder's side of host calls: the host's own control listener, which only the holder
//! knows how to reach and authenticate to, and the host's event stream, which only the
//! holder follows.
//!
//! The host announces its loopback HTTP listener on its stdout (a line holding
//! `http://127.0.0.1:<port>`), which the holder reads from a pipe it owns and then copies to
//! the host's log. The holder makes the password the host accepts and hands it to the host
//! in its environment, so no module instance ever holds it.

use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::header;
use serde_json::Value;
use std::io::{BufRead, Write};
use std::time::Duration;

/// How long a call waits for the host to announce its listener after the holder started it.
pub const ANNOUNCE_WITHIN: Duration = Duration::from_secs(60);

/// How long a finite read or a mutation may take before the holder gives up on its answer.
/// A mutation given up on is `unknown`: it may have taken effect.
pub const CALL_WITHIN: Duration = Duration::from_secs(60);

/// The largest answer the holder takes from its host for one call.
pub const ANSWER_BYTES: usize = 32 << 20;

/// How long the host's event stream may stay silent before the holder takes the connection
/// for dead and connects again, reporting a break. OpenCode 2.2.3 sends a `: heartbeat`
/// comment on an idle stream about every 15 s, so a live connection is never this quiet; a
/// half-open one is (the machine slept, or a stalled host kept the socket open).
pub const EVENTS_IDLE: Duration = Duration::from_secs(180);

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
pub enum CallError {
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

/// Ends a call's connection to the host when dropped: a cancelled call closes its socket,
/// so the host sees the caller gone.
pub struct Connection(tokio::task::JoinHandle<()>);

impl Connection {
    /// Ends the connection from elsewhere, as dropping it would.
    pub fn abort_handle(&self) -> tokio::task::AbortHandle {
        self.0.abort_handle()
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// The host's control listener, once announced, and the authorization it takes.
#[derive(Clone)]
pub struct HostControl {
    address: tokio::sync::watch::Receiver<Option<String>>,
    authorization: String,
}

impl HostControl {
    /// Follow `output`, the host's stdout, for the listener it announces, copying every line
    /// to `log` with each of `secrets` (the host's password, its plugin's token) masked.
    /// Answers the control, whose calls wait for the announcement.
    pub fn follow(
        output: std::process::ChildStdout,
        mut log: std::fs::File,
        username: &str,
        password: &str,
        secrets: Vec<String>,
    ) -> Self {
        let (announce, address) = tokio::sync::watch::channel(None);
        std::thread::spawn(move || {
            let mut reader = std::io::BufReader::new(output);
            let mut line = String::new();
            loop {
                line.clear();
                match reader.read_line(&mut line) {
                    Ok(0) | Err(_) => return,
                    Ok(_) => {}
                }
                let mut copied = line.clone();
                for secret in secrets.iter().filter(|secret| !secret.is_empty()) {
                    copied = copied.replace(secret.as_str(), "[redacted]");
                }
                let _ = log.write_all(copied.as_bytes());
                if announce.borrow().is_none() {
                    if let Some(found) = announced(&line) {
                        let _ = announce.send(Some(found));
                    }
                }
            }
        });
        use base64::Engine;
        Self {
            address,
            authorization: format!(
                "Basic {}",
                base64::engine::general_purpose::STANDARD.encode(format!("{username}:{password}"))
            ),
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

    async fn send(
        &self,
        method: &str,
        path: &str,
        body: Option<&Value>,
        accept: Option<&str>,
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
        self.open(method, path, &headers, Full::new(Bytes::from(bytes)))
            .await
    }

    /// Send one request to the host with `headers` and `body`, which streams through
    /// unchanged, and answer the response as it arrives, its body still streaming. The
    /// request is authorized with the host's password, which never leaves the holder.
    /// Dropping the returned [`Connection`] ends the call, so the host sees its caller gone.
    pub async fn open<B>(
        &self,
        method: &str,
        path: &str,
        headers: &[(header::HeaderName, header::HeaderValue)],
        body: B,
    ) -> Result<(hyper::Response<hyper::body::Incoming>, Connection), CallError>
    where
        B: hyper::body::Body<Data = Bytes> + Send + 'static,
        B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    {
        let address = self.address().await?;
        let stream = tokio::net::TcpStream::connect(&address)
            .await
            .map_err(|error| CallError::NotSent(error.to_string()))?;
        let (mut sender, connection) =
            hyper::client::conn::http1::handshake::<_, B>(hyper_util::rt::TokioIo::new(stream))
                .await
                .map_err(|error| CallError::NotSent(error.to_string()))?;
        let connection = Connection(tokio::spawn(async move {
            let _ = connection.await;
        }));
        let mut request = hyper::Request::builder()
            .method(method)
            .uri(path)
            .header(header::HOST, &address)
            .header(header::AUTHORIZATION, &self.authorization);
        for (name, value) in headers {
            request = request.header(name, value);
        }
        let request = request
            .body(body)
            .map_err(|error| CallError::NotSent(error.to_string()))?;
        // From here the request may have reached the host: a failure is a lost answer.
        let response = sender
            .send_request(request)
            .await
            .map_err(|error| CallError::Lost(error.to_string()))?;
        Ok((response, connection))
    }

    /// One call: its status and its answer, as JSON when it parses, else as text.
    pub async fn call(
        &self,
        method: &str,
        path: &str,
        body: Option<&Value>,
    ) -> Result<(u16, Value), CallError> {
        let work = async {
            let (response, _connection) = self.send(method, path, body, None).await?;
            let status = response.status().as_u16();
            let bytes = Limited::new(response.into_body(), ANSWER_BYTES)
                .collect()
                .await
                .map_err(|error| CallError::Lost(error.to_string()))?
                .to_bytes();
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
        let mut connected_before = false;
        loop {
            match self
                .send("GET", path, None, Some("text/event-stream"))
                .await
            {
                Ok((response, _connection)) if response.status().is_success() => {
                    if connected_before {
                        event(None);
                    }
                    connected_before = true;
                    let mut body = response.into_body();
                    let mut lines = Lines::default();
                    let mut data: Vec<String> = Vec::new();
                    // A stream that stays silent past the idle bound is taken for dead.
                    while let Ok(Some(frame)) =
                        tokio::time::timeout(EVENTS_IDLE, body.frame()).await
                    {
                        let Ok(frame) = frame else { break };
                        let Ok(chunk) = frame.into_data() else {
                            continue;
                        };
                        lines.feed(&chunk, |line| {
                            let line = String::from_utf8_lossy(line);
                            let line = line.trim_end_matches('\r');
                            if line.is_empty() {
                                if !data.is_empty() {
                                    event(Some(data.join("\n")));
                                    data.clear();
                                }
                            } else if let Some(value) = line.strip_prefix("data:") {
                                data.push(value.strip_prefix(' ').unwrap_or(value).to_owned());
                            }
                            true
                        });
                    }
                }
                Ok(_) | Err(_) => {}
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
}

/// The lines of a stream that arrives in pieces of any size. One large event (a long
/// tool result, a replaced reply) can arrive in hundreds of small pieces, and the one task
/// reading the stream serves every session's events: so each byte is searched for a line
/// end once, from where the last search stopped, and the lines a piece completes leave
/// the buffer together. The work then grows with the bytes that arrive, never with the
/// bytes times the pieces or the lines they carry.
#[derive(Default)]
struct Lines {
    /// The start of a line whose end hasn't arrived yet.
    pending: Vec<u8>,
    /// How much of `pending` was already searched for a line end and holds none.
    searched: usize,
    /// For tests: the bytes searched and the bytes moved within the buffer so far.
    #[cfg(test)]
    work: usize,
}

impl Lines {
    /// Take `bytes`, handing each line they complete to `line` without its `\n`, oldest
    /// first. Answers `false` as soon as `line` does, handing it nothing more.
    fn feed(&mut self, bytes: &[u8], mut line: impl FnMut(&[u8]) -> bool) -> bool {
        self.pending.extend_from_slice(bytes);
        let mut start = 0;
        let mut from = self.searched;
        let mut going = true;
        while going {
            let Some(end) = self.pending[from..].iter().position(|byte| *byte == b'\n') else {
                break;
            };
            #[cfg(test)]
            {
                self.work += end + 1;
            }
            let end = from + end;
            going = line(&self.pending[start..end]);
            start = end + 1;
            from = start;
        }
        // Past the last line end, the bytes were searched to the end unless `line` stopped
        // the search first.
        let searched = if going { self.pending.len() } else { from };
        #[cfg(test)]
        {
            self.work += searched - from;
            if start > 0 {
                self.work += self.pending.len() - start;
            }
        }
        self.pending.drain(..start);
        self.searched = searched - start;
        going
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
    use super::Lines;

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
                seen.push(line.len());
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
        let mut take = |line: &[u8]| {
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
