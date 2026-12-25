//! A proxy, and servers with public names behind it, all on this computer.
//!
//! The settings of a proxy are the process's environment variables. So a test that needs some
//! runs itself again in a process of its own ([`in_a_process_of_its_own`]), and no other test
//! sees them.

use super::*;
use base64::Engine as _;
use bytes::Bytes;
use http_body_util::{BodyExt, Empty};
use hyper::Request;
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use rustls::pki_types::PrivatePkcs8KeyDer;
use std::io::{Read as _, Write as _};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

/// Every variable that names a proxy or an exception from one.
pub(crate) const VARIABLES: [&str; 8] = [
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "ALL_PROXY",
    "NO_PROXY",
    "http_proxy",
    "https_proxy",
    "all_proxy",
    "no_proxy",
];

/// Run the test `name` (its whole path) again as a process of its own, with these variables and
/// no others about a proxy. `false` in that process, which then does the test's work.
pub(crate) fn in_a_process_of_its_own(name: &str, variables: &[(&str, &str)]) -> bool {
    const CHILD: &str = "THALAMUS_TEST_PROXY_CHILD";
    if std::env::var(CHILD).is_ok_and(|child| child == name) {
        return false;
    }
    let mut command = std::process::Command::new(std::env::current_exe().unwrap());
    command.args(["--exact", name, "--include-ignored", "--nocapture"]);
    for variable in VARIABLES {
        command.env_remove(variable);
    }
    let output = command
        .env(CHILD, name)
        .envs(variables.iter().copied())
        .output()
        .unwrap();
    let said = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && said.contains("1 passed"),
        "{said}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    true
}

/// Run `work` in a process of its own, for a test that starts a real harness behind a proxy.
pub(crate) fn alone(name: &str, work: impl Future<Output = ()>) {
    if !in_a_process_of_its_own(name, &[]) {
        let mut runtime = tokio::runtime::Builder::new_multi_thread();
        let runtime = runtime.worker_threads(4).enable_all().build().unwrap();
        runtime.block_on(work);
    }
}

/// The files under `folder` that hold `word`.
pub(crate) fn files_naming(folder: &Path, word: &str) -> Vec<PathBuf> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(folder).into_iter().flatten().flatten() {
        let path = entry.path();
        // No link is followed, and nothing else than a file is read.
        let Ok(kind) = entry.file_type() else {
            continue;
        };
        if kind.is_dir() {
            found.extend(files_naming(&path, word));
        } else if kind.is_file() {
            let bytes = std::fs::read(&path).unwrap_or_default();
            if bytes
                .windows(word.len())
                .any(|part| part == word.as_bytes())
            {
                found.push(path);
            }
        }
    }
    found
}

/// What the stand-in proxy does with a request.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Answers {
    /// It connects, whatever the name is, to the one server behind it.
    Connects,
    /// The same, but only for a request that brings this sign-in.
    To(&'static str),
    /// It answers with this status.
    Refuses(u16),
    /// It refuses this server alone.
    RefusesOnly(&'static str),
    /// It takes the request and says nothing.
    Silent,
    /// It speaks SOCKS5, and connects.
    Socks5,
}

/// The name and password in the settings of [`Proxy::of_this_process`].
pub(crate) const SIGN_IN: &str = "some-one:pass-word";

/// A proxy on this computer. Everybody who asks it is written down.
pub(crate) struct Proxy {
    pub(crate) address: SocketAddr,
    asked: Arc<Mutex<Vec<String>>>,
}

impl Proxy {
    pub(crate) fn start(answers: Answers, server: SocketAddr) -> Self {
        Self::listen(answers, server, None)
    }

    /// The proxy of this whole process, which has to be [`alone`]: every variable names it with
    /// [`SIGN_IN`]. Whatever server somebody wants, it leads to `plain`, a server on this
    /// computer that answers under `names` with a certificate trusted here.
    pub(crate) fn of_this_process(
        answers: Answers,
        folder: &Path,
        names: &[&str],
        plain: SocketAddr,
    ) -> Self {
        let certificate = Certificate::new(folder, names);
        let proxy = Self::start(answers, certificate.before(plain));
        for name in ["HTTPS_PROXY", "HTTP_PROXY"] {
            std::env::set_var(name, format!("http://{SIGN_IN}@{}", proxy.address));
        }
        for name in ["SSL_CERT_FILE", "NODE_EXTRA_CA_CERTS"] {
            std::env::set_var(name, &certificate.file);
        }
        proxy
    }

    fn listen(
        answers: Answers,
        server: SocketAddr,
        tls: Option<Arc<rustls::ServerConfig>>,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let asked: Arc<Mutex<Vec<String>>> = Arc::default();
        let log = asked.clone();
        std::thread::spawn(move || {
            while let Ok((socket, _)) = listener.accept() {
                let (log, tls) = (log.clone(), tls.clone());
                std::thread::spawn(move || match tls {
                    // Only its own answer goes through TLS here: the tests of an encrypted
                    // proxy look at what it was asked.
                    Some(tls) => {
                        let tls = rustls::ServerConnection::new(tls).unwrap();
                        let mut stream = rustls::StreamOwned::new(tls, socket);
                        let head = read_head(&mut stream);
                        log.lock().unwrap().push(target_of(&head));
                        let _ = stream.write_all(b"HTTP/1.1 403 Forbidden\r\n\r\n");
                    }
                    None => serve(socket, answers, server, &log),
                });
            }
        });
        Self { address, asked }
    }

    pub(crate) fn url(&self) -> String {
        format!("http://{}", self.address)
    }

    /// The servers it was asked for, as `host:port`, in order.
    pub(crate) fn asked(&self) -> Vec<String> {
        self.asked.lock().unwrap().clone()
    }
}

fn read_head(stream: &mut impl std::io::Read) -> String {
    let (mut head, mut byte) = (Vec::new(), [0]);
    while !head.ends_with(b"\r\n\r\n") && stream.read(&mut byte).is_ok_and(|read| read > 0) {
        head.push(byte[0]);
    }
    String::from_utf8(head).unwrap()
}

fn target_of(head: &str) -> String {
    let line = head.lines().next().unwrap_or_default();
    line.strip_prefix("CONNECT ")
        .and_then(|line| line.strip_suffix(" HTTP/1.1"))
        .unwrap_or(line)
        .to_owned()
}

fn serve(mut socket: TcpStream, answers: Answers, server: SocketAddr, log: &Mutex<Vec<String>>) {
    if matches!(answers, Answers::Socks5) {
        let mut greeting = [0; 3];
        socket.read_exact(&mut greeting).unwrap();
        assert_eq!(greeting, [5, 1, 0]);
        socket.write_all(&[5, 0]).unwrap();
        let mut request = [0; 5];
        socket.read_exact(&mut request).unwrap();
        assert_eq!(request[..4], [5, 1, 0, 3], "it must be asked for a name");
        let mut name = vec![0; request[4].into()];
        socket.read_exact(&mut name).unwrap();
        let mut port = [0; 2];
        socket.read_exact(&mut port).unwrap();
        let (name, port) = (String::from_utf8(name).unwrap(), u16::from_be_bytes(port));
        log.lock().unwrap().push(format!("{name}:{port}"));
        socket.write_all(&[5, 0, 0, 1, 0, 0, 0, 0, 0, 0]).unwrap();
        return join(socket, server);
    }
    let head = read_head(&mut socket);
    let target = target_of(&head);
    log.lock().unwrap().push(target.clone());
    let refused = match answers {
        Answers::Refuses(status) => Some(status),
        Answers::RefusesOnly(host) => target.starts_with(host).then_some(403),
        Answers::To(sign_in) => {
            let sign_in = base64::prelude::BASE64_STANDARD.encode(sign_in);
            let header = format!("proxy-authorization: basic {sign_in}").to_lowercase();
            (!head.to_lowercase().contains(&header)).then_some(407)
        }
        Answers::Connects | Answers::Socks5 => None,
        Answers::Silent => {
            std::thread::sleep(Duration::from_secs(60));
            return;
        }
    };
    match refused {
        Some(status) => {
            let wants = if status == 407 {
                "Proxy-Authenticate: Basic realm=\"proxy\"\r\n"
            } else {
                ""
            };
            let answer = format!(
                "HTTP/1.1 {status} No\r\n{wants}Content-Length: 0\r\nConnection: close\r\n\r\n"
            );
            let _ = socket.write_all(answer.as_bytes());
        }
        None => {
            let _ = socket.write_all(b"HTTP/1.1 200 Connection established\r\n\r\n");
            join(socket, server);
        }
    }
}

/// Hand everything on in both directions until both ends are done.
fn join(client: TcpStream, server: SocketAddr) {
    let server = TcpStream::connect(server).unwrap();
    let hand_on = |mut from: TcpStream, mut to: TcpStream| {
        std::thread::spawn(move || {
            let _ = std::io::copy(&mut from, &mut to);
            let _ = to.shutdown(std::net::Shutdown::Write);
        })
    };
    let there = hand_on(client.try_clone().unwrap(), server.try_clone().unwrap());
    let back = hand_on(server, client);
    let _ = (there.join(), back.join());
}

/// The certificate of the servers behind the proxy, and the file that makes a program trust it.
pub(crate) struct Certificate {
    pub(crate) file: PathBuf,
    config: Arc<rustls::ServerConfig>,
}

impl Certificate {
    pub(crate) fn new(folder: &Path, names: &[&str]) -> Self {
        let names: Vec<_> = names.iter().map(|name| (*name).to_owned()).collect();
        let signed = rcgen::generate_simple_self_signed(names).unwrap();
        let file = folder.join("stand-in-certificate.pem");
        let text = base64::prelude::BASE64_STANDARD.encode(signed.cert.der());
        let lines: Vec<_> = text.as_bytes().chunks(64).collect();
        let lines = String::from_utf8(lines.join(&b"\n"[..])).unwrap();
        let text = format!("-----BEGIN CERTIFICATE-----\n{lines}\n-----END CERTIFICATE-----\n");
        std::fs::write(&file, text).unwrap();
        let key = PrivatePkcs8KeyDer::from(signed.key_pair.serialize_der());
        let config = rustls::ServerConfig::builder_with_provider(provider())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![signed.cert.der().clone()], key.into())
            .unwrap();
        Self {
            file,
            config: Arc::new(config),
        }
    }

    /// The variable by which a process of our own trusts it. In a child of the test it takes
    /// the place of the system's list.
    pub(crate) fn trusted(&self) -> (&'static str, &str) {
        ("SSL_CERT_FILE", self.file.to_str().unwrap())
    }

    /// The server `plain` with TLS in front of it.
    fn before(&self, plain: SocketAddr) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let address = listener.local_addr().unwrap();
        let tls = tokio_rustls::TlsAcceptor::from(self.config.clone());
        std::thread::spawn(move || {
            run(async move {
                let listener = tokio::net::TcpListener::from_std(listener).unwrap();
                while let Ok((socket, _)) = listener.accept().await {
                    let tls = tls.clone();
                    tokio::spawn(async move {
                        let mut near = tls.accept(socket).await?;
                        let mut far = tokio::net::TcpStream::connect(plain).await?;
                        tokio::io::copy_bidirectional(&mut near, &mut far).await
                    });
                }
            })
        });
        address
    }

    /// A server that answers each connection's request with `body`.
    pub(crate) fn server(&self, body: &'static str) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let config = self.config.clone();
        std::thread::spawn(move || {
            while let Ok((socket, _)) = listener.accept() {
                let tls = rustls::ServerConnection::new(config.clone()).unwrap();
                std::thread::spawn(move || {
                    let mut stream = rustls::StreamOwned::new(tls, socket);
                    let head = read_head(&mut stream).to_lowercase();
                    let length = head
                        .lines()
                        .find_map(|line| line.strip_prefix("content-length: "))
                        .map_or(0, |length| length.parse().unwrap());
                    let mut sent = vec![0; length];
                    if stream.read_exact(&mut sent).is_ok() {
                        let length = body.len();
                        let answer = format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {length}\r\n\
                             Connection: close\r\n\r\n{body}"
                        );
                        let _ = stream.write_all(answer.as_bytes());
                        stream.conn.send_close_notify();
                        let _ = stream.flush();
                    }
                });
            }
        });
        address
    }
}

const SERVER: &str = "https://provider.example/hello";

async fn get(url: &str, connector: Connector) -> Result<Bytes, Box<dyn std::error::Error>> {
    let client = Client::builder(TokioExecutor::new()).build(connector);
    let request = Request::get(url).body(Empty::<Bytes>::new())?;
    let reply = client.request(request).await?;
    Ok(reply.into_body().collect().await?.to_bytes())
}

fn run<T>(work: impl Future<Output = T>) -> T {
    let mut runtime = tokio::runtime::Builder::new_current_thread();
    runtime.enable_all().build().unwrap().block_on(work)
}

#[test]
fn a_request_goes_through_the_proxy_of_the_computer() {
    let name = "upstream_tls::proxy_tests::a_request_goes_through_the_proxy_of_the_computer";
    let folder = tempfile::tempdir().unwrap();
    let certificate = Certificate::new(folder.path(), &["provider.example"]);
    for (answers, before) in [
        (Answers::Connects, "http://"),
        (
            Answers::To("some one:pass:word"),
            "http://some%20one:pass%3Aword@",
        ),
        (Answers::Socks5, "socks5://"),
    ] {
        let proxy = Proxy::start(answers, certificate.server("hello"));
        let url = format!("{before}{}", proxy.address);
        if !in_a_process_of_its_own(name, &[("HTTPS_PROXY", &url), certificate.trusted()]) {
            let answer = run(get(SERVER, connector().unwrap())).unwrap();
            assert_eq!(answer, "hello");
            return;
        }
        assert_eq!(proxy.asked(), ["provider.example:443"], "{answers:?}");
    }
}

/// The certificate of the proxy itself has to pass, too.
#[test]
fn a_proxy_may_itself_be_reached_over_tls() {
    let name = "upstream_tls::proxy_tests::a_proxy_may_itself_be_reached_over_tls";
    let folder = tempfile::tempdir().unwrap();
    let certificate = Certificate::new(folder.path(), &["localhost"]);
    let nowhere = "127.0.0.1:9".parse().unwrap();
    let proxy = Proxy::listen(Answers::Connects, nowhere, Some(certificate.config.clone()));
    let url = format!("https://localhost:{}", proxy.address.port());
    let settings = [("HTTPS_PROXY", url.as_str()), certificate.trusted()];
    if !in_a_process_of_its_own(name, &settings) {
        let error = run(get(SERVER, connector().unwrap())).unwrap_err();
        assert_eq!(connection_fault(&*error), Some(Fault::ProxyRefused));
        return;
    }
    assert_eq!(proxy.asked(), ["provider.example:443"]);
}

#[test]
fn a_proxy_that_fails_is_named_and_never_gone_around() {
    let name = "upstream_tls::proxy_tests::a_proxy_that_fails_is_named_and_never_gone_around";
    const EXPECTED: &str = "THALAMUS_TEST_EXPECTED_FAULT";
    let folder = tempfile::tempdir().unwrap();
    let certificate = Certificate::new(folder.path(), &["provider.example"]);
    let server = certificate.server("hello");
    for (answers, code) in [
        (Some(Answers::Refuses(403)), "proxy_refused"),
        (Some(Answers::Refuses(502)), "proxy_refused"),
        (Some(Answers::Refuses(407)), "proxy_wants_sign_in"),
        (Some(Answers::Silent), "proxy_unreachable"),
        (None, "proxy_unreachable"),
    ] {
        let proxy = Proxy::start(answers.unwrap_or(Answers::Connects), server);
        let address = match answers {
            Some(_) => proxy.address,
            None => {
                let closed = TcpListener::bind("127.0.0.1:0").unwrap();
                closed.local_addr().unwrap()
            }
        };
        let url = format!("http://name:pass-word@{address}");
        let settings = [("HTTPS_PROXY", url.as_str()), (EXPECTED, code)];
        if in_a_process_of_its_own(name, &settings) {
            assert_eq!(proxy.asked().len(), usize::from(answers.is_some()));
            continue;
        }
        let code = std::env::var(EXPECTED).unwrap();
        let place = std::env::var("HTTPS_PROXY").unwrap();
        let place = place.rsplit_once('@').unwrap().1;
        let connector = connector_within(Duration::from_secs(2)).unwrap();
        let error = run(get(SERVER, connector)).unwrap_err();
        let fault = connection_fault(&*error).unwrap();
        let run_error = fault.run_error(proxy_words(&*error).unwrap());
        assert_eq!(run_error.provider_code, code);
        assert_eq!(run_error.class == "permanent", code != "proxy_unreachable");
        assert!(run_error.message.contains(place), "{run_error:?}");
        assert!(!format!("{run_error:?} {error:?}").contains("pass-word"));
        return;
    }
}

#[test]
fn this_computer_is_reached_without_the_proxy() {
    let name = "upstream_tls::proxy_tests::this_computer_is_reached_without_the_proxy";
    let folder = tempfile::tempdir().unwrap();
    let certificate = Certificate::new(folder.path(), &["localhost", "127.0.0.1"]);
    let proxy = Proxy::start(Answers::Refuses(403), "127.0.0.1:9".parse().unwrap());
    let url = proxy.url();
    let settings = [
        ("HTTPS_PROXY", url.as_str()),
        ("HTTP_PROXY", &url),
        certificate.trusted(),
    ];
    if !in_a_process_of_its_own(name, &settings) {
        let port = certificate.server("hello").port();
        // This process has a certificate of its own, so its server isn't trusted. That it is
        // asked for one at all shows the direct way.
        for host in ["localhost", "127.0.0.1"] {
            let url = format!("https://{host}:{port}/");
            let error = run(get(&url, connector().unwrap())).unwrap_err();
            assert_eq!(connection_fault(&*error), Some(Fault::Untrusted), "{host}");
        }
        return;
    }
    assert!(proxy.asked().is_empty());
}

/// Whoever connects to the internet in another way would miss the proxy.
#[test]
fn only_this_file_makes_a_connector() {
    fn look(folder: &Path, found: &mut Vec<PathBuf>) {
        for entry in std::fs::read_dir(folder).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                look(&path, found);
            } else if path.extension().is_some_and(|ext| ext == "rs") {
                let text = std::fs::read_to_string(&path).unwrap();
                if text.contains("HttpsConnectorBuilder") {
                    found.push(path);
                }
            }
        }
    }
    let source = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut found = Vec::new();
    look(&source, &mut found);
    found.sort();
    let ours = source.join("upstream_tls");
    // Paths are ordered by their parts, so the folder comes before the file.
    assert_eq!(
        found,
        [ours.join("proxy_tests.rs"), ours.with_extension("rs")]
    );
}
