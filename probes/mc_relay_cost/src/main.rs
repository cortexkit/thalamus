use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::{body::Body, server::conn::http1, service::service_fn, Request, Response};
use hyper_util::rt::TokioIo;
use std::{
    convert::Infallible,
    io,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, UnixListener, UnixStream},
    sync::Mutex,
};

const HEADER_LEN: usize = 21;
const CAP: usize = 3 * 1024 * 1024;

// subc v2 uses a little-endian body length within its fixed 21-byte header.
// No additional length prefix or JSON envelope is inserted around the body.
#[derive(Debug, PartialEq, Eq)]
struct Header {
    len: u32,
    kind: u8,
    correlation: u64,
}

impl Header {
    fn encode(&self) -> [u8; HEADER_LEN] {
        let mut bytes = [0; HEADER_LEN];
        bytes[..4].copy_from_slice(&self.len.to_le_bytes());
        bytes[4] = 2; // Protocol version.
        bytes[5] = self.kind; // REQUEST = 0, RESPONSE = 1.
        bytes[7..9].copy_from_slice(&1_u16.to_le_bytes()); // Synthetic channel, held fixed across paths.
        bytes[9..13].copy_from_slice(&7_u32.to_le_bytes()); // Synthetic epoch, held fixed across paths.
        bytes[13..21].copy_from_slice(&self.correlation.to_le_bytes());
        bytes
    }

    fn decode(bytes: [u8; HEADER_LEN]) -> io::Result<Self> {
        let len = u32::from_le_bytes(bytes[..4].try_into().unwrap());
        if len as usize > CAP
            || bytes[4] != 2
            || bytes[5] > 1
            || bytes[6] != 0
            || bytes[7..9] != 1_u16.to_le_bytes()
            || bytes[9..13] != 7_u32.to_le_bytes()
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid frame header",
            ));
        }
        Ok(Self {
            len,
            kind: bytes[5],
            correlation: u64::from_le_bytes(bytes[13..21].try_into().unwrap()),
        })
    }
}

async fn read_frame(socket: &mut UnixStream) -> io::Result<(Header, Vec<u8>)> {
    let mut bytes = [0; HEADER_LEN];
    socket.read_exact(&mut bytes).await?;
    let header = Header::decode(bytes)?;
    let mut body = vec![0; header.len as usize];
    socket.read_exact(&mut body).await?;
    Ok((header, body))
}

async fn write_frame(socket: &mut UnixStream, header: &Header, body: &[u8]) -> io::Result<()> {
    if header.len as usize != body.len() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "frame length mismatch",
        ));
    }
    socket.write_all(&header.encode()).await?;
    socket.write_all(body).await
}

struct Hop {
    upstream: Mutex<UnixStream>,
    sequence: AtomicU64,
    requests: AtomicU64,
}

impl Hop {
    fn new(upstream: UnixStream) -> Self {
        Self {
            upstream: Mutex::new(upstream),
            sequence: AtomicU64::new(1),
            requests: AtomicU64::new(0),
        }
    }
}

struct State {
    single: Hop,
    chained: Hop,
    second: Arc<Hop>,
    echo_requests: Arc<AtomicU64>,
    http_echo_requests: AtomicU64,
    http_connections: AtomicU64,
}

async fn echo(mut socket: UnixStream, requests: Arc<AtomicU64>) -> io::Result<()> {
    loop {
        let (mut header, body) = read_frame(&mut socket).await?;
        if header.kind != 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "expected request",
            ));
        }
        // The synthetic owner returns an unchanged, same-sized view, not a JSON parse.
        header.kind = 1;
        write_frame(&mut socket, &header, &body).await?;
        requests.fetch_add(1, Ordering::Relaxed);
    }
}

async fn framed_relay(mut socket: UnixStream, hop: Arc<Hop>) -> io::Result<()> {
    loop {
        let (mut header, body) = read_frame(&mut socket).await?;
        if header.kind != 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "expected request",
            ));
        }
        // Both forwarding legs call relay: identical framing, buffering and socket I/O.
        let body = relay(Bytes::from(body), &hop).await?;
        header.kind = 1;
        write_frame(&mut socket, &header, &body).await?;
    }
}

fn process_cpu() -> io::Result<(u64, u64)> {
    let mut usage = std::mem::MaybeUninit::<libc::rusage>::uninit();
    // getrusage initializes the entire structure on success. RUSAGE_SELF includes
    // all server threads but excludes other processes competing for the host.
    if unsafe { libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) } != 0 {
        return Err(io::Error::last_os_error());
    }
    let usage = unsafe { usage.assume_init() };
    let micros = |time: libc::timeval| time.tv_sec as u64 * 1_000_000 + time.tv_usec as u64;
    Ok((micros(usage.ru_utime), micros(usage.ru_stime)))
}

async fn relay(body: Bytes, hop: &Hop) -> io::Result<Vec<u8>> {
    let correlation = hop.sequence.fetch_add(1, Ordering::Relaxed);
    let header = Header {
        len: body.len() as u32,
        kind: 0,
        correlation,
    };
    let mut socket = hop.upstream.lock().await;
    write_frame(&mut socket, &header, &body).await?;
    let (reply, body) = read_frame(&mut socket).await?;
    if reply.kind != 1 || reply.correlation != correlation || reply.len != header.len {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "mismatched echo reply",
        ));
    }
    hop.requests.fetch_add(1, Ordering::Relaxed);
    Ok(body)
}

fn response(status: u16, body: impl Into<Bytes>) -> Response<Full<Bytes>> {
    Response::builder()
        .status(status)
        .header("Content-Type", "application/json")
        .body(Full::new(body.into()))
        .unwrap()
}

async fn serve<B>(
    request: Request<B>,
    state: Arc<State>,
) -> Result<Response<Full<Bytes>>, Infallible>
where
    B: Body,
    B::Error: std::error::Error + Send + Sync + 'static,
{
    let route = request.uri().path().to_owned();
    let result = match (request.method().as_str(), request.uri().path()) {
        ("GET", "/stats") => match process_cpu() {
            Ok((user_us, system_us)) => response(
                200,
                serde_json::to_vec(&serde_json::json!({
                    "user_us": user_us,
                    "system_us": system_us,
                    "relay_requests": state.single.requests.load(Ordering::Relaxed),
                    "chained_requests": state.chained.requests.load(Ordering::Relaxed),
                    "second_relay_requests": state.second.requests.load(Ordering::Relaxed),
                    "echo_requests": state.echo_requests.load(Ordering::Relaxed),
                    "http_echo_requests": state.http_echo_requests.load(Ordering::Relaxed),
                    "http_connections": state.http_connections.load(Ordering::Relaxed),
                }))
                .unwrap(),
            ),
            Err(error) => response(500, error.to_string()),
        },
        ("POST", "/transform" | "/echo" | "/chain") => {
            if request
                .headers()
                .get("authorization")
                .map(|value| value.as_bytes())
                != Some(b"Bearer synthetic-benchmark")
            {
                response(401, "unauthorized")
            } else {
                match Limited::new(request.into_body(), CAP).collect().await {
                    Ok(body) => {
                        let body = body.to_bytes();
                        if route == "/echo" {
                            state.http_echo_requests.fetch_add(1, Ordering::Relaxed);
                            response(200, body)
                        } else {
                            let hop = if route == "/chain" {
                                &state.chained
                            } else {
                                &state.single
                            };
                            match relay(body, hop).await {
                                Ok(body) => response(200, body),
                                Err(error) => response(502, error.to_string()),
                            }
                        }
                    }
                    Err(error) => response(413, error.to_string()),
                }
            }
        }
        _ => response(404, "not found"),
    };
    Ok(result)
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let path = std::env::args()
        .nth(1)
        .ok_or("usage: mc-relay-cost SOCKET_PATH")?;
    let unix = UnixListener::bind(&path)?;
    let chain_path = format!("{path}.relay");
    let chain_unix = UnixListener::bind(&chain_path)?;
    let tcp = TcpListener::bind("127.0.0.1:0").await?;
    let state = Arc::new(State {
        single: Hop::new(UnixStream::connect(&path).await?),
        chained: Hop::new(UnixStream::connect(&chain_path).await?),
        second: Arc::new(Hop::new(UnixStream::connect(&path).await?)),
        echo_requests: Arc::new(AtomicU64::new(0)),
        http_echo_requests: AtomicU64::new(0),
        http_connections: AtomicU64::new(0),
    });
    let echo_requests = state.echo_requests.clone();
    tokio::spawn(async move {
        loop {
            let (socket, _) = unix.accept().await.expect("echo accept failed");
            let requests = echo_requests.clone();
            tokio::spawn(async move {
                if let Err(error) = echo(socket, requests).await {
                    if error.kind() != io::ErrorKind::UnexpectedEof {
                        eprintln!("echo failed: {error}");
                    }
                }
            });
        }
    });
    let second = state.second.clone();
    tokio::spawn(async move {
        loop {
            let (socket, _) = chain_unix.accept().await.expect("relay accept failed");
            let hop = second.clone();
            tokio::spawn(async move {
                if let Err(error) = framed_relay(socket, hop).await {
                    if error.kind() != io::ErrorKind::UnexpectedEof {
                        eprintln!("framed relay failed: {error}");
                    }
                }
            });
        }
    });
    println!(
        "{}",
        serde_json::json!({ "origin": format!("http://{}", tcp.local_addr()?), "socket": path })
    );
    loop {
        let (socket, _) = tcp.accept().await?;
        socket.set_nodelay(true)?;
        state.http_connections.fetch_add(1, Ordering::Relaxed);
        let state = state.clone();
        tokio::spawn(async move {
            let service = service_fn(move |request| serve(request, state.clone()));
            if let Err(error) = http1::Builder::new()
                .serve_connection(TokioIo::new(socket), service)
                .await
            {
                eprintln!("HTTP connection failed: {error}");
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn header_matches_subc_v2_little_endian_layout() {
        let header = Header {
            len: 0x010203,
            kind: 0,
            correlation: 0x0102030405060708,
        };
        let encoded = header.encode();
        assert_eq!(
            encoded,
            [3, 2, 1, 0, 2, 0, 0, 1, 0, 7, 0, 0, 0, 8, 7, 6, 5, 4, 3, 2, 1]
        );
        assert_eq!(Header::decode(encoded).unwrap(), header);
    }

    #[test]
    fn decoder_rejects_oversized_and_invalid_headers() {
        let valid = Header {
            len: 10,
            kind: 1,
            correlation: 9,
        }
        .encode();
        let mut large = valid;
        large[..4].copy_from_slice(&((CAP + 1) as u32).to_le_bytes());
        assert!(Header::decode(large).is_err());
        for offset in [4, 5, 6, 7, 9] {
            let mut invalid = valid;
            invalid[offset] = 255;
            assert!(Header::decode(invalid).is_err(), "offset {offset}");
        }
    }

    #[tokio::test]
    async fn reader_accepts_fragmented_header_and_body() {
        let (mut writer, mut reader) = UnixStream::pair().unwrap();
        let expected = Header {
            len: 5,
            kind: 0,
            correlation: 42,
        };
        let header = expected.encode();
        let sender = tokio::spawn(async move {
            for byte in header.into_iter().chain([0xff, 0, 1, 2, 3]) {
                writer.write_all(&[byte]).await.unwrap();
                tokio::task::yield_now().await;
            }
        });
        let (actual, body) = read_frame(&mut reader).await.unwrap();
        assert_eq!(actual, expected);
        assert_eq!(body, [0xff, 0, 1, 2, 3]);
        sender.await.unwrap();
    }

    #[tokio::test]
    async fn writer_rejects_length_mismatch() {
        let (mut writer, _) = UnixStream::pair().unwrap();
        let header = Header {
            len: 1,
            kind: 0,
            correlation: 1,
        };
        assert_eq!(
            write_frame(&mut writer, &header, b"wrong")
                .await
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidInput
        );
    }

    #[tokio::test]
    async fn relay_preserves_opaque_non_json_bytes_and_counts_the_echo() {
        let (upstream, peer) = UnixStream::pair().unwrap();
        let hop = Hop::new(upstream);
        let requests = Arc::new(AtomicU64::new(0));
        let echo_task = tokio::spawn(echo(peer, requests.clone()));
        let body = Bytes::from_static(&[0xff, 0, 123, 125, 0]);
        assert_eq!(relay(body.clone(), &hop).await.unwrap(), body);
        assert_eq!(hop.requests.load(Ordering::Relaxed), 1);
        // The sender increments its counter after the socket write; let that task finish.
        tokio::task::yield_now().await;
        assert_eq!(requests.load(Ordering::Relaxed), 1);
        echo_task.abort();
    }

    #[tokio::test]
    async fn http_echo_needs_no_unix_peer_and_enforces_shared_admission() {
        let (single, single_peer) = UnixStream::pair().unwrap();
        let (chained, chained_peer) = UnixStream::pair().unwrap();
        let (second, second_peer) = UnixStream::pair().unwrap();
        drop((single_peer, chained_peer, second_peer));
        let state = Arc::new(State {
            single: Hop::new(single),
            chained: Hop::new(chained),
            second: Arc::new(Hop::new(second)),
            echo_requests: Arc::new(AtomicU64::new(0)),
            http_echo_requests: AtomicU64::new(0),
            http_connections: AtomicU64::new(0),
        });
        let opaque = Bytes::from_static(&[0xff, 0, 123, 125, 0]);
        let request = Request::post("/echo")
            .header("authorization", "Bearer synthetic-benchmark")
            .body(Full::new(opaque.clone()))
            .unwrap();
        let reply = serve(request, state.clone()).await.unwrap();
        assert_eq!(reply.status(), 200);
        assert_eq!(
            reply.into_body().collect().await.unwrap().to_bytes(),
            opaque
        );
        assert_eq!(state.http_echo_requests.load(Ordering::Relaxed), 1);
        assert_eq!(state.single.requests.load(Ordering::Relaxed), 0);
        assert_eq!(state.chained.requests.load(Ordering::Relaxed), 0);
        assert_eq!(state.second.requests.load(Ordering::Relaxed), 0);
        assert_eq!(state.echo_requests.load(Ordering::Relaxed), 0);

        for route in ["/echo", "/transform", "/chain"] {
            let unauthorized = Request::post(route).body(Full::new(Bytes::new())).unwrap();
            assert_eq!(
                serve(unauthorized, state.clone()).await.unwrap().status(),
                401
            );
            let oversized = Request::post(route)
                .header("authorization", "Bearer synthetic-benchmark")
                .body(Full::new(Bytes::from(vec![0; CAP + 1])))
                .unwrap();
            assert_eq!(serve(oversized, state.clone()).await.unwrap().status(), 413);
        }
        assert_eq!(state.http_echo_requests.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn http_relay_chain_adds_exactly_one_identical_opaque_forward_leg() {
        let (single, single_peer) = UnixStream::pair().unwrap();
        let (chained, chained_peer) = UnixStream::pair().unwrap();
        let (second, second_peer) = UnixStream::pair().unwrap();
        let state = Arc::new(State {
            single: Hop::new(single),
            chained: Hop::new(chained),
            second: Arc::new(Hop::new(second)),
            echo_requests: Arc::new(AtomicU64::new(0)),
            http_echo_requests: AtomicU64::new(0),
            http_connections: AtomicU64::new(0),
        });
        let single_echo = tokio::spawn(echo(single_peer, state.echo_requests.clone()));
        let second_echo = tokio::spawn(echo(second_peer, state.echo_requests.clone()));
        state.second.sequence.store(41, Ordering::Relaxed);
        let second_relay = tokio::spawn(framed_relay(chained_peer, state.second.clone()));
        let opaque = Bytes::from_static(&[0xff, 0, 123, 125, 0]);
        for route in ["/transform", "/chain", "/chain"] {
            let request = Request::post(route)
                .header("authorization", "Bearer synthetic-benchmark")
                .body(Full::new(opaque.clone()))
                .unwrap();
            let reply = serve(request, state.clone()).await.unwrap();
            assert_eq!(reply.status(), 200);
            assert_eq!(
                reply.into_body().collect().await.unwrap().to_bytes(),
                opaque
            );
        }
        assert_eq!(state.single.requests.load(Ordering::Relaxed), 1);
        assert_eq!(state.chained.requests.load(Ordering::Relaxed), 2);
        assert_eq!(state.second.requests.load(Ordering::Relaxed), 2);
        tokio::task::yield_now().await;
        assert_eq!(state.echo_requests.load(Ordering::Relaxed), 3);
        assert_eq!(state.http_echo_requests.load(Ordering::Relaxed), 0);
        single_echo.abort();
        second_echo.abort();
        second_relay.abort();
    }
}
