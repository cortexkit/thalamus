use std::{fs::File, net::SocketAddr, process::Command};

use flate2::{write::GzEncoder, Compression};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::Notify,
    task::JoinHandle,
};

use super::*;
use crate::harness_versions::list_tests;

/// A tarball with `files`, each a name, its mode and its bytes.
pub(crate) fn tarball(files: &[(&str, u32, &[u8])]) -> Vec<u8> {
    let mut tar = tar::Builder::new(GzEncoder::new(Vec::new(), Compression::default()));
    for (name, mode, bytes) in files {
        let mut header = tar::Header::new_ustar();
        header.set_mode(*mode);
        header.set_size(bytes.len() as u64);
        header.set_cksum();
        tar.append_data(&mut header, name, *bytes).unwrap();
    }
    tar.into_inner().unwrap().finish().unwrap()
}

/// A program's tarball: a real executable at `entry` that answers `--version` with `stdout`.
pub(crate) fn program(entry: &str, stdout: &str) -> Vec<u8> {
    let folder = tempfile::tempdir().unwrap();
    let executable = folder.path().join("program");
    let source = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/harness-install/native-version.c");
    let built = Command::new("cc")
        .arg(source)
        .arg(format!("-DPROBE_OUTPUT=\"{stdout}\""))
        .arg("-o")
        .arg(&executable)
        .output()
        .unwrap();
    let errors = String::from_utf8_lossy(&built.stderr);
    assert!(built.status.success(), "{errors}");
    tarball(&[(entry, 0o755, &std::fs::read(executable).unwrap())])
}

/// npm's tarball of a package. Only Windows reads its `prebuilds/win32-x64.node`.
fn package(name: &str, version: &str) -> Vec<u8> {
    let json = json!({"name": name, "version": version}).to_string();
    tarball(&[
        ("package/dist/server.js", 0o644, name.as_bytes()),
        ("package/package.json", 0o644, json.as_bytes()),
        ("package/prebuilds/win32-x64.node", 0o644, b"native"),
    ])
}

struct Shelf {
    files: BTreeMap<String, Vec<u8>>,
    asked: Vec<String>,
    /// Send so much of a file, then wait.
    held: Option<(String, usize)>,
}

/// A stand-in for npm's registry on a loopback address.
pub(crate) struct Registry {
    address: SocketAddr,
    shelf: Arc<Mutex<Shelf>>,
    release: Arc<Notify>,
    serving: JoinHandle<()>,
}

impl Drop for Registry {
    fn drop(&mut self) {
        self.serving.abort();
    }
}

impl Registry {
    pub(crate) async fn start() -> Self {
        let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let shelf = Arc::new(Mutex::new(Shelf {
            files: BTreeMap::new(),
            asked: Vec::new(),
            held: None,
        }));
        let release = Arc::new(Notify::new());
        let (files, go_on) = (shelf.clone(), release.clone());
        Self {
            address: server.local_addr().unwrap(),
            shelf,
            release,
            serving: tokio::spawn(async move {
                loop {
                    let (socket, _) = server.accept().await.unwrap();
                    tokio::spawn(answer(socket, files.clone(), go_on.clone()));
                }
            }),
        }
    }

    /// Keep `bytes` as version `version` of `name`, and answer its place in the list.
    pub(crate) fn put(&self, name: &str, version: &str, bytes: Vec<u8>) -> Value {
        let path = path(name, version);
        let listed = json!({
            "url": format!("http://{}{path}", self.address),
            "sha256": sha256(&bytes),
            "bytes": bytes.len(),
        });
        self.shelf.lock().unwrap().files.insert(path, bytes);
        listed
    }

    /// A version of OpenCode in the list, with all its files here. The program answers with
    /// its version.
    pub(crate) fn opencode(&self, version: &str, revision: &str) -> Value {
        let bytes = program("package/bin/opencode", &format!("opencode v{version}"));
        let mut artifact = self.put("@opencode/cli-linux-x64", version, bytes);
        artifact["kind"] = json!("tgz");
        artifact["entry"] = json!("package/bin/opencode");
        let sign_ins = list_tests::sign_ins(revision, |name, version| {
            self.put(name, version, package(name, version))
        });
        json!({"version": version, "label": "verified", "min_level": 2,
            "artifacts": {"linux-x64": artifact}, "sign_ins": sign_ins})
    }

    /// A set of Pi's sign-in plugins in the list, with all its files here. Each says that it
    /// loads in the Pis that `peer` names.
    pub(crate) fn pi_sign_ins(&self, revision: &str, peer: &str) -> Value {
        list_tests::pi_sign_ins(revision, |name, version| {
            let json = json!({"name": name, "version": version,
                "peerDependencies": {"@earendil-works/pi-coding-agent": peer}});
            let files = [
                ("package/package.json", 0o644, json.to_string().into_bytes()),
                ("package/index.js", 0o644, revision.as_bytes().to_vec()),
            ];
            let files: Vec<_> = files
                .iter()
                .map(|(name, mode, bytes)| (*name, *mode, &bytes[..]))
                .collect();
            // Sets differ in their files, so each has addresses of its own.
            self.put(name, &format!("{version}-{revision}"), tarball(&files))
        })
    }

    /// The names of the files asked for so far, in order. Empties the record.
    pub(crate) fn asked(&self) -> Vec<String> {
        std::mem::take(&mut self.shelf.lock().unwrap().asked)
    }

    /// Stop version `version` of `name` after `sent` bytes, until `go_on`.
    pub(crate) fn hold(&self, name: &str, version: &str, sent: usize) {
        self.shelf.lock().unwrap().held = Some((path(name, version), sent));
    }

    pub(crate) fn go_on(&self) {
        self.release.notify_one();
    }
}

fn path(name: &str, version: &str) -> String {
    let file = name.rsplit('/').next().unwrap();
    format!("/{name}/-/{file}-{version}.tgz")
}

async fn answer(mut socket: TcpStream, shelf: Arc<Mutex<Shelf>>, release: Arc<Notify>) {
    let mut request = Vec::new();
    while !request.ends_with(b"\r\n\r\n") {
        request.push(socket.read_u8().await.unwrap());
    }
    let request = String::from_utf8(request).unwrap();
    let path = request.split(' ').nth(1).unwrap().to_owned();
    let (body, held) = {
        let mut shelf = shelf.lock().unwrap();
        shelf.asked.push(path.clone());
        let held = shelf.held.take_if(|(held, _)| *held == path);
        (shelf.files[&path].clone(), held)
    };
    let head = format!(
        "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: {}\r\n\r\n",
        body.len()
    );
    // The installer may refuse the answer and hang up before all of it is written.
    let _ = socket.write_all(head.as_bytes()).await;
    let (first, rest) = body.split_at(held.map_or(0, |(_, sent)| sent));
    if !first.is_empty() {
        let _ = socket.write_all(first).await;
        release.notified().await;
    }
    let _ = socket.write_all(rest).await;
}

/// Answer one request with `body`, naming `length` when given, into `file`.
async fn download(
    body: &'static [u8],
    length: Option<usize>,
    file: File,
    sha256: &str,
    size: Option<u64>,
) -> (Result<File>, u64) {
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/file", server.local_addr().unwrap());
    let serve = async move {
        let (mut socket, _) = server.accept().await.unwrap();
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            request.push(socket.read_u8().await.unwrap());
        }
        let length = length.map_or(String::new(), |n| format!("Content-Length: {n}\r\n"));
        let head = format!("HTTP/1.1 200 OK\r\nConnection: close\r\n{length}\r\n");
        // The reader may refuse the answer and hang up before it is written.
        let _ = socket.write_all(head.as_bytes()).await;
        let _ = socket.write_all(body).await;
    };
    let mut received = 0;
    let source = download::source(Harness::ClaudeCode, &url).unwrap();
    let read = download::verified(source, file, sha256, size, |progress| {
        received = progress.received_bytes;
    });
    let (result, ()) = tokio::join!(read, serve);
    (result, received)
}

fn sha256(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

/// The error of a download onto a disk that is full, as the system reports one.
pub(crate) async fn disk_full() -> InstallError {
    let full = File::options().write(true).open("/dev/full").unwrap();
    let digest = sha256(b"body");
    download(b"body", Some(4), full, &digest, None)
        .await
        .0
        .unwrap_err()
}

#[tokio::test]
async fn a_download_names_why_it_failed_from_where_it_did() {
    let file = || tempfile::tempfile().unwrap();
    let digest = sha256(b"body");
    let cause = |result: (Result<File>, u64)| result.0.unwrap_err().cause;
    assert!(download(b"body", Some(4), file(), &digest, Some(4))
        .await
        .0
        .is_ok());
    assert_eq!(
        cause(download(b"body", Some(4), file(), &sha256(b"other"), None).await),
        FailureCause::ChecksumMismatch
    );
    // The connection ends before the announced length.
    assert_eq!(
        cause(download(b"body", Some(9), file(), &digest, None).await),
        FailureCause::DownloadFailed
    );
    assert_eq!(disk_full().await.cause, FailureCause::DiskFull);
}

/// With a size in the list, a body that goes on past it is refused there, whether the
/// server says how long it is or not. The digest is right, so only the size can refuse it.
#[tokio::test]
async fn a_body_longer_than_the_list_says_is_refused() {
    let digest = sha256(b"body");
    let file = || tempfile::tempfile().unwrap();
    let (announced, received) = download(b"body", Some(4), file(), &digest, Some(3)).await;
    let error = announced.unwrap_err();
    assert_eq!(error.cause, FailureCause::ChecksumMismatch);
    assert!(error.reason.contains("longer than the size"), "{error}");
    assert_eq!(
        received, 0,
        "an announced length is refused before the body"
    );
    let (silent, _) = download(b"body", None, file(), &digest, Some(3)).await;
    assert_eq!(silent.unwrap_err().cause, FailureCause::ChecksumMismatch);
}

/// A program comes only from its publisher's own place, whatever the list says.
#[test]
fn a_program_comes_only_from_its_publisher() {
    let claude = "https://registry.npmjs.org/@anthropic-ai/claude-code-linux-x64/-/claude-code-linux-x64-2.1.357.tgz";
    let google = [
        "https://storage.googleapis.com/antigravity-public/antigravity-cli/1.5.29-1/linux-x64/cli_linux_x64.tar.gz",
        "https://github.com/google-antigravity/antigravity-cli/releases/download/1.6.1/agy_cli_windows_x64.zip",
    ];
    let taken = |harness, url: &str| download::source(harness, url).is_ok();
    assert!(taken(Harness::ClaudeCode, claude));
    assert!(!taken(Harness::Antigravity, claude));
    for url in google {
        assert!(taken(Harness::Antigravity, url), "{url}");
        assert!(!taken(Harness::ClaudeCode, url), "{url}");
    }
    for url in [
        "http://registry.npmjs.org/@anthropic-ai/claude-code/-/claude-code-2.tgz",
        "https://registry.npmjs.org/@anthropic-ai/../left-pad/-/left-pad-1.tgz",
        "https://registry.npmjs.org/@anthropic-ai/%2e%2e/left-pad/-/left-pad-1.tgz",
        "https://registry.npmjs.org/@anthropic-ai//left-pad",
        "https://registry.npmjs.org/@anthropic-ai/a?b",
        "https://registry.npmjs.org/@anthropic-ai/a#b",
        "https://registry.npmjs.org/@anthropic-ai/",
        "https://registry.npmjs.org.example/@anthropic-ai/a",
        "https://somebody@registry.npmjs.org/@anthropic-ai/a",
        "https://registry.npmjs.org:8443/@anthropic-ai/a",
    ] {
        assert!(!taken(Harness::ClaudeCode, url), "{url}");
    }
}

/// GitHub keeps a release's files at another host and sends each request there. The request goes
/// on once, and only to a host that is known for the publisher.
#[tokio::test]
async fn a_download_goes_on_once_to_a_known_host_only() {
    let digest = sha256(b"body");
    let files = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let known: &'static str = Box::leak(files.local_addr().unwrap().to_string().into_boxed_str());
    let hosts: &'static [&'static str] = Box::leak(vec![known].into_boxed_slice());
    let stranger = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let elsewhere = stranger.local_addr().unwrap();
    let ok = "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 4\r\n\r\nbody".to_owned();
    let moved = |to: String| {
        format!("HTTP/1.1 302 Found\r\nConnection: close\r\nLocation: {to}\r\nContent-Length: 0\r\n\r\n")
    };
    for (first, second, taken) in [
        (
            moved(format!("http://{known}/file?signed=1")),
            Some(ok.clone()),
            true,
        ),
        // A second redirect is a refusal, even to the same host.
        (
            moved(format!("http://{known}/file")),
            Some(moved(format!("http://{known}/again"))),
            false,
        ),
        (moved(format!("http://{elsewhere}/file")), None, false),
        (moved(format!("http://somebody@{known}/file")), None, false),
        (moved(format!("https://{known}/file")), None, false),
        (moved("/file".into()), None, false),
    ] {
        let publisher = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/file", publisher.local_addr().unwrap());
        let source = download::Source::sending_to(url.parse().unwrap(), hosts);
        let answer = async |server: &TcpListener, answer: &str| {
            let (mut socket, _) = server.accept().await.unwrap();
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                request.push(socket.read_u8().await.unwrap());
            }
            socket.write_all(answer.as_bytes()).await.unwrap();
        };
        let file = tempfile::tempfile().unwrap();
        let read = download::verified(source, file, &digest, None, |_| ());
        let (result, ()) = tokio::join!(read, async {
            answer(&publisher, &first).await;
            if let Some(second) = &second {
                answer(&files, second).await;
            }
        });
        assert_eq!(result.is_ok(), taken, "{first}");
    }
    use futures_util::FutureExt;
    assert!(stranger.accept().now_or_never().is_none());
    assert!(files.accept().now_or_never().is_none());
}

/// OpenCode comes from its own packages, and its sign-in plugins from CortexKit's and the few
/// others this build knows, each from npm's own place for that very package.
#[test]
fn a_sign_in_plugins_packages_come_from_npm_under_their_own_names() {
    let npm = |path: &str| format!("https://registry.npmjs.org/{path}");
    let opencode = npm("@opencode/cli-linux-x64/-/cli-linux-x64-2.6.7.tgz");
    assert!(download::source(Harness::OpenCode, &opencode).is_ok());
    assert!(download::source(Harness::ClaudeCode, &opencode).is_err());
    let core = npm("@cortexkit/store/-/store-0.2.4.tgz");
    assert!(download::source(Harness::OpenCode, &core).is_err());

    let taken = |name: &str, path: &str| download::package_source(name, &npm(path)).is_ok();
    for (name, path) in [
        ("@cortexkit/store", "@cortexkit/store/-/store-0.2.4.tgz"),
        ("jsonc-parser", "jsonc-parser/-/jsonc-parser-3.3.1.tgz"),
        ("xxhash-wasm", "xxhash-wasm/-/xxhash-wasm-1.1.0.tgz"),
        ("zod", "zod/-/zod-4.6.7.tgz"),
    ] {
        assert!(taken(name, path), "{name}");
    }
    for (name, path) in [
        ("left-pad", "left-pad/-/left-pad-1.3.0.tgz"),
        ("@opencode/cli-linux-x64", "@opencode/cli-linux-x64/-/a.tgz"),
        ("@cortexkit/a/b", "@cortexkit/a/b/-/b-1.tgz"),
        // Another package's file under the name of a known one.
        ("zod", "left-pad/-/left-pad-1.3.0.tgz"),
        ("@cortexkit/store", "@cortexkit/other/-/store-0.2.4.tgz"),
        ("zod", "zod/-/../../left-pad/-/left-pad-1.3.0.tgz"),
        ("zod", "zod/-/%2e%2e/a.tgz"),
        ("zod", "zod/-/a.tgz?b"),
    ] {
        assert!(!taken(name, path), "{name} from {path}");
    }
    for url in [
        "http://registry.npmjs.org/zod/-/zod-4.6.7.tgz",
        "https://registry.npmjs.org.example/zod/-/zod-4.6.7.tgz",
        "https://somebody@registry.npmjs.org/zod/-/zod-4.6.7.tgz",
    ] {
        assert!(download::package_source("zod", url).is_err(), "{url}");
    }
}

#[test]
fn a_program_is_downloaded_through_the_computers_proxy() {
    use crate::upstream_tls::proxy_tests::{in_a_process_of_its_own, Answers, Certificate, Proxy};
    let name = "harness_install::download_tests::\
                a_program_is_downloaded_through_the_computers_proxy";
    let folder = tempfile::tempdir().unwrap();
    let certificate = Certificate::new(folder.path(), &["registry.npmjs.org"]);
    let proxy = Proxy::start(Answers::Connects, certificate.server("a program"));
    let url = proxy.url();
    if in_a_process_of_its_own(name, &[("HTTPS_PROXY", &*url), certificate.trusted()]) {
        assert_eq!(proxy.asked(), ["registry.npmjs.org:443"]);
        return;
    }
    let from = "https://registry.npmjs.org/@anthropic-ai/claude/-/claude.tgz";
    let source = download::source(DiscoverableHarness::ClaudeCode, from).unwrap();
    let digest = format!("{:x}", Sha256::digest("a program"));
    let file = tempfile::tempfile().unwrap();
    let mut runtime = tokio::runtime::Builder::new_current_thread();
    let read = runtime
        .enable_all()
        .build()
        .unwrap()
        .block_on(async { download::verified(source, file, &digest, None, |_| {}).await });
    let mut text = String::new();
    std::io::Read::read_to_string(&mut read.unwrap(), &mut text).unwrap();
    assert_eq!(text, "a program");
}

#[test]
fn a_download_that_finds_no_connection_says_why() {
    use crate::upstream_tls::proxy_tests::{in_a_process_of_its_own, Answers, Certificate, Proxy};
    const EXPECTED: &str = "THALAMUS_TEST_EXPECTED_FAULT";
    let name = "harness_install::download_tests::a_download_that_finds_no_connection_says_why";
    let folder = tempfile::tempdir().unwrap();
    // Trusted by nobody: the process that asks isn't told of it.
    let certificate = Certificate::new(folder.path(), &["registry.npmjs.org"]);
    let server = certificate.server("a program");
    for (answers, expected) in [
        (Some(Answers::Refuses(403)), "proxy_refused"),
        (Some(Answers::Refuses(407)), "proxy_wants_sign_in"),
        (None, "proxy_unreachable"),
        (Some(Answers::Connects), "tls_untrusted"),
    ] {
        let proxy = Proxy::start(answers.unwrap_or(Answers::Connects), server);
        let url = match answers {
            Some(_) => proxy.url(),
            None => {
                let closed = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
                format!("http://{}", closed.local_addr().unwrap())
            }
        };
        let settings = [("HTTPS_PROXY", url.as_str()), (EXPECTED, expected)];
        if in_a_process_of_its_own(name, &settings) {
            continue;
        }
        let from = "https://registry.npmjs.org/@anthropic-ai/claude/-/claude.tgz";
        let source = download::source(DiscoverableHarness::ClaudeCode, from).unwrap();
        let file = tempfile::tempfile().unwrap();
        let mut runtime = tokio::runtime::Builder::new_current_thread();
        let runtime = runtime.enable_all().build().unwrap();
        let read = runtime
            .block_on(async { download::verified(source, file, "", None, |_| {}).await })
            .unwrap_err();
        let expected = std::env::var(EXPECTED).unwrap();
        assert_eq!(read.cause, FailureCause::DownloadFailed);
        assert_eq!(read.connection.map(Fault::code), Some(&*expected));
        let place = std::env::var("HTTPS_PROXY").unwrap();
        let words = match &*expected {
            "tls_untrusted" => "this computer doesn't trust the server's certificate",
            _ => place.strip_prefix("http://").unwrap(),
        };
        assert!(read.reason.contains(words), "{read}");
        return;
    }
}

/// The error of a download that found no connection because of `connection`.
pub(crate) fn not_connected(words: &str, connection: Fault) -> InstallError {
    download::not_connected(words, Some(connection))
}
