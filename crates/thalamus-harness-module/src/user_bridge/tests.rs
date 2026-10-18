//! The user bridge: its configuration, store namespace, plugin-facing files, management
//! operations, admission endpoint, per-session tokens and relay scope.
use super::*;
use crate::{
    core_client::{CoreClient, CoreError},
    health::Health,
    management::{dispatch_live_as, Request},
    pi::mc_tests::{Answer, FakeMc},
    tests::scratch,
};
use async_trait::async_trait;
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{HeaderMap, StatusCode};
use hyper_util::rt::TokioIo;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use subc_protocol::Principal;
use thalamus_harness_opencode::host::MagicContextLaunch;

const ADMIT: &str = "/bridge/v2/user/admit";
const VERSION: &str = "1.18.35";

struct Scratch(PathBuf);
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn prefrontal() -> Principal {
    Principal::Reserved {
        module_id: "prefrontal-core".into(),
    }
}
fn scope(reference: &str) -> SessionScope {
    serde_json::from_value(json!({"owner":"reserved:prefrontal-core","ref":reference,"epoch":4}))
        .unwrap()
}
fn mc_launch(root: &Path) -> MagicContextLaunch {
    MagicContextLaunch {
        host_runner: root.join("host-runner.js"),
        project_root: root.join("configured-project"),
        connection_file: root.join("mc/subc.json"),
        storage_dir: root.join("mc/store"),
        config_path: root.join("mc/magic-context.jsonc"),
    }
}
fn mode(path: &Path) -> u32 {
    fs::metadata(path).unwrap().permissions().mode() & 0o777
}

struct Http {
    status: StatusCode,
    headers: HeaderMap,
    body: Vec<u8>,
}
impl Http {
    fn json(&self) -> Value {
        serde_json::from_slice(&self.body)
            .unwrap_or_else(|_| panic!("not JSON: {}", String::from_utf8_lossy(&self.body)))
    }
}
async fn http(
    url: &str,
    path: &str,
    bearer: Option<&str>,
    headers: &[(&str, String)],
    body: Vec<u8>,
) -> Http {
    let address = url.strip_prefix("http://").unwrap();
    let stream = tokio::net::TcpStream::connect(address).await.unwrap();
    let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .unwrap();
    let task = tokio::spawn(async move {
        let _ = connection.await;
    });
    let mut request = hyper::Request::builder()
        .method("POST")
        .uri(path)
        .header("Host", address);
    if let Some(token) = bearer {
        request = request.header("Authorization", format!("Bearer {token}"));
    }
    for (name, value) in headers {
        request = request.header(*name, value);
    }
    let response = sender
        .send_request(request.body(Full::new(Bytes::from(body))).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let headers = response.headers().clone();
    let body = response
        .into_body()
        .collect()
        .await
        .unwrap()
        .to_bytes()
        .to_vec();
    task.abort();
    Http {
        status,
        headers,
        body,
    }
}
fn json_headers() -> [(&'static str, String); 1] {
    [("Content-Type", "application/json".to_owned())]
}
async fn admit(url: &str, secret: &str, session: &str, root: &Path) -> Http {
    http(
        url,
        ADMIT,
        Some(secret),
        &json_headers(),
        json!({"session":session,"project_root":root,"opencode_version":VERSION})
            .to_string()
            .into_bytes(),
    )
    .await
}
fn deadline_ms() -> String {
    (std::time::SystemTime::now() + std::time::Duration::from_secs(5))
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis()
        .to_string()
}
async fn mc_request(url: &str, token: &str, session: &str, root: &Path, id: &str) -> Http {
    http(
        url,
        "/bridge/v2/mc/request",
        Some(token),
        &[
            ("content-type", "application/octet-stream".into()),
            ("x-thalamus-project-root", root.display().to_string()),
            ("x-thalamus-session", session.into()),
            ("x-thalamus-request-id", id.into()),
            ("x-thalamus-deadline-ms", deadline_ms()),
        ],
        b"{\"method\":\"transform.hook\"}".to_vec(),
    )
    .await
}
fn envelope(session: &str, id: &str) -> Value {
    json!({"protocol_version":2,"request_id":format!("00000000-0000-4000-8000-{id:0>12}"),"session_id":session})
}
async fn bridge_post(url: &str, token: &str, path: &str, body: Value) -> Http {
    http(
        url,
        path,
        Some(token),
        &json_headers(),
        body.to_string().into_bytes(),
    )
    .await
}

/// A bridge listener with the user bridge enabled and its relay served by a fake Magic
/// Context, plus the enrollment store behind it.
struct Fixture {
    root: Scratch,
    project: PathBuf,
    bridge: Bridge,
    enrollments: Arc<Enrollments>,
    secret: String,
    fake: Arc<FakeMc>,
}
fn fixture(name: &str) -> Fixture {
    let root = Scratch(scratch::scratch(name));
    let (store, _) = crate::tests::open(&root.0.join("store.sqlite"));
    let project = root.0.join("project");
    fs::create_dir_all(&project).unwrap();
    let enrollments = Arc::new(Enrollments::open(store).unwrap());
    let fake = Arc::new(FakeMc::default());
    let bridge = Bridge::start(Arc::new(Health::default())).unwrap();
    let secret = bridge
        .enable_user(enrollments.clone(), mc_launch(&root.0), Some(fake.relay()))
        .unwrap();
    Fixture {
        root,
        project,
        bridge,
        enrollments,
        secret,
        fake,
    }
}
impl Fixture {
    fn enroll(&self, session: &str, root: &Path, reference: &str) {
        let enrolled = self
            .enrollments
            .enroll(Enrollment {
                session: session.into(),
                harness: OpenHarness::Opencode,
                project_root: root.display().to_string(),
                scope: scope(reference),
                enrolled_at_ms: 7,
            })
            .unwrap();
        assert!(matches!(enrolled, Enrolled::New(_)));
    }
    /// Enrolls and admits `session` at the fixture's project; returns its token.
    async fn admitted(&self, session: &str, reference: &str) -> String {
        self.enroll(session, &self.project, reference);
        let reply = admit(&self.bridge.url, &self.secret, session, &self.project).await;
        assert_eq!(reply.status, StatusCode::OK, "{}", reply.json());
        reply.json()["session_token"].as_str().unwrap().to_owned()
    }
}

struct NullCore;
#[async_trait]
impl CoreClient for NullCore {
    async fn call(&self, _: &str, _: Vec<u8>) -> Result<Vec<u8>, CoreError> {
        Ok(br#"{"ok":true}"#.to_vec())
    }
}
fn user_config(root: &Path) -> crate::opencode::Config {
    fs::write(root.join("host-runner.js"), "").unwrap();
    let mc = mc_launch(root);
    serde_json::from_value(json!({
        "magic_context":{"enabled":true,"host_runner":mc.host_runner,"project_root":mc.project_root,
            "connection_file":mc.connection_file,"storage_dir":mc.storage_dir,"config_path":mc.config_path},
        "mc_relay":{"enabled":true,"connection_file":root.join("subc.json")},
        "user_bridge":{"enabled":true}
    }))
    .unwrap()
}
/// A module manager over the store at `root`, its data directory at `root/data`.
fn manager(root: &Path, config: crate::opencode::Config) -> crate::opencode::Manager {
    let (store, ledger) = crate::tests::open(&root.join("store.sqlite"));
    crate::opencode::Manager::new_with_store(
        config,
        root.join("data"),
        ledger,
        Arc::new(NullCore),
        Arc::new(Health::default()),
        Some(store),
    )
    .unwrap()
}
fn files(root: &Path) -> PathBuf {
    root.join("data").join(DIRECTORY)
}
fn read_json(path: &Path) -> Value {
    serde_json::from_slice(&fs::read(path).unwrap()).unwrap()
}
async fn op(
    manager: &crate::opencode::Manager,
    principal: Option<Principal>,
    method: &str,
    params: Value,
) -> Value {
    let request: Request =
        serde_json::from_value(json!({"method":method,"params":params})).unwrap();
    dispatch_live_as(request, Some("caller"), principal.as_ref(), manager)
        .await
        .unwrap()
}
fn enroll_params(session: &str, root: &Path, reference: &str) -> Value {
    json!({"harness":"opencode","session":session,"project_root":root,
        "scope":{"owner":"reserved:prefrontal-core","ref":reference,"epoch":4}})
}

#[test]
fn user_bridge_requires_the_mc_lane_and_relay_and_defaults_off() {
    let root = Scratch(scratch::scratch("user-bridge-config"));
    let path = root.0.join("harness.json");
    let check = |config: Value| {
        fs::write(&path, config.to_string()).unwrap();
        crate::opencode::Config::from_path(path.clone()).map(|c| c.user_bridge.enabled)
    };
    let mut config = serde_json::to_value(json!({
        "magic_context":{"enabled":true},
        "mc_relay":{"enabled":true,"connection_file":root.0.join("subc.json")},
        "user_bridge":{"enabled":true}
    }))
    .unwrap();
    config["magic_context"]["enabled"] = json!(false);
    assert_eq!(
        check(config.clone()).unwrap_err().to_string(),
        "user_bridge_requires_mc_lane"
    );
    config["magic_context"]["enabled"] = json!(true);
    config["mc_relay"]["enabled"] = json!(false);
    assert_eq!(
        check(config.clone()).unwrap_err().to_string(),
        "user_bridge_requires_relay"
    );
    config["mc_relay"]["enabled"] = json!(true);
    assert!(check(config.clone()).unwrap(), "a complete config refused");
    config["user_bridge"]["unknown"] = json!(true);
    assert!(
        check(config.clone()).is_err(),
        "unknown user_bridge key accepted"
    );
    let off: crate::opencode::Config =
        serde_json::from_value(json!({"executable":"","plugin":""})).unwrap();
    assert!(!off.user_bridge.enabled, "the user bridge must default off");
}

#[tokio::test]
async fn start_writes_private_files_atomically_and_shutdown_removes_the_endpoint() {
    let root = Scratch(scratch::scratch("user-bridge-files"));
    let manager = manager(&root.0, user_config(&root.0));
    let dir = files(&root.0);
    assert_eq!(mode(&dir), 0o700);
    let endpoint = read_json(&dir.join(ENDPOINT_FILE));
    assert_eq!(mode(&dir.join(ENDPOINT_FILE)), 0o600);
    assert_eq!(mode(&dir.join(ENROLLED_FILE)), 0o600);
    let mut keys: Vec<_> = endpoint.as_object().unwrap().keys().cloned().collect();
    keys.sort();
    assert_eq!(keys, ["module_instance", "secret", "url", "version"]);
    assert_eq!(endpoint["version"], 1);
    let secret = endpoint["secret"].as_str().unwrap();
    assert!(
        secret.len() == 64
            && secret
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
        "{secret}"
    );
    assert!(endpoint["url"]
        .as_str()
        .unwrap()
        .starts_with("http://127.0.0.1:"));
    let instance = endpoint["module_instance"].as_str().unwrap();
    assert_eq!(
        uuid::Uuid::parse_str(instance).unwrap().get_version_num(),
        4
    );
    assert_eq!(
        read_json(&dir.join(ENROLLED_FILE)),
        json!({"version":1,"sessions":{}})
    );
    // A rewrite replaces the file by rename (a new inode) and leaves no temporary file.
    let before = fs::metadata(dir.join(ENROLLED_FILE)).unwrap().ino();
    let enrolled = op(
        &manager,
        Some(Principal::Direct),
        "harness.user_session.enroll",
        enroll_params("ses_a", &root.0, "carrier"),
    )
    .await;
    assert_eq!(enrolled["ok"], true, "{enrolled}");
    assert_ne!(fs::metadata(dir.join(ENROLLED_FILE)).unwrap().ino(), before);
    assert_eq!(mode(&dir.join(ENROLLED_FILE)), 0o600);
    let mut names: Vec<_> = fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    assert_eq!(names, [ENDPOINT_FILE, ENROLLED_FILE]);
    manager.shutdown().await;
    assert!(
        !dir.join(ENDPOINT_FILE).exists(),
        "endpoint left after shutdown"
    );
    assert!(dir.join(ENROLLED_FILE).exists());
}

#[tokio::test]
async fn restart_makes_a_fresh_secret_and_keeps_enrollments() {
    let root = Scratch(scratch::scratch("user-bridge-restart"));
    let dir = files(&root.0);
    let first = manager(&root.0, user_config(&root.0));
    let endpoint = read_json(&dir.join(ENDPOINT_FILE));
    let enrolled = op(
        &first,
        Some(prefrontal()),
        "harness.user_session.enroll",
        enroll_params("ses_a", &root.0, "carrier"),
    )
    .await;
    assert_eq!(enrolled["ok"], true, "{enrolled}");
    first.shutdown().await;
    drop(first);
    // The previous run's file is gone; this start writes the store's view again.
    fs::remove_file(dir.join(ENROLLED_FILE)).unwrap();
    let second = manager(&root.0, user_config(&root.0));
    let restarted = read_json(&dir.join(ENDPOINT_FILE));
    assert_ne!(restarted["secret"], endpoint["secret"], "secret reused");
    assert_ne!(restarted["module_instance"], endpoint["module_instance"]);
    let listed = op(
        &second,
        Some(Principal::Direct),
        "harness.user_session.list",
        json!({}),
    )
    .await;
    assert_eq!(listed["sessions"][0]["session"], "ses_a", "{listed}");
    assert_eq!(
        listed["sessions"][0]["enrolled_at_ms"],
        enrolled["enrollment"]["enrolled_at_ms"]
    );
    assert_eq!(
        read_json(&dir.join(ENROLLED_FILE))["sessions"]["ses_a"]["project_root"],
        json!(root.0)
    );
    // The old secret no longer admits.
    let old = admit(
        restarted["url"].as_str().unwrap(),
        endpoint["secret"].as_str().unwrap(),
        "ses_a",
        &root.0,
    )
    .await;
    assert_eq!(old.status, StatusCode::UNAUTHORIZED);
    second.shutdown().await;
}

#[tokio::test]
async fn enroll_unenroll_and_list_are_idempotent_and_conflicts_are_named() {
    let root = Scratch(scratch::scratch("user-bridge-ops"));
    let manager = manager(&root.0, user_config(&root.0));
    let operator = || Some(Principal::Direct);
    let enroll = "harness.user_session.enroll";
    let first = op(
        &manager,
        operator(),
        enroll,
        enroll_params("ses_a", &root.0, "carrier"),
    )
    .await;
    assert_eq!(first["ok"], true, "{first}");
    assert_eq!(first["enrollment"]["project_root"], json!(root.0));
    let again = op(
        &manager,
        operator(),
        enroll,
        enroll_params("ses_a", &root.0, "carrier"),
    )
    .await;
    assert_eq!(again, first, "an identical enroll is not idempotent");
    for conflicting in [
        enroll_params("ses_a", &root.0.join("other"), "carrier"),
        enroll_params("ses_a", &root.0, "another-scope"),
    ] {
        let reply = op(&manager, operator(), enroll, conflicting).await;
        assert_eq!(reply, json!({"ok":false,"error":"enrollment_conflict"}));
    }
    let mut pi = enroll_params("ses_b", &root.0, "carrier");
    pi["harness"] = json!("pi");
    assert_eq!(
        op(&manager, operator(), enroll, pi).await["error"],
        "harness_unsupported"
    );
    assert_eq!(
        op(
            &manager,
            operator(),
            enroll,
            enroll_params("ses_b", Path::new("relative"), "carrier")
        )
        .await["error"],
        "project_root_relative"
    );
    assert_eq!(
        op(
            &manager,
            operator(),
            enroll,
            enroll_params(" ", &root.0, "carrier")
        )
        .await["error"],
        "session_invalid"
    );
    let second = op(
        &manager,
        operator(),
        enroll,
        enroll_params("ses_b", &root.0, "carrier"),
    )
    .await;
    assert_eq!(second["ok"], true);
    let listed = op(&manager, operator(), "harness.user_session.list", json!({})).await;
    let sessions: Vec<_> = listed["sessions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s["session"].clone())
        .collect();
    assert_eq!(sessions, [json!("ses_a"), json!("ses_b")]);
    let mirrored = read_json(&files(&root.0).join(ENROLLED_FILE));
    assert_eq!(
        mirrored,
        json!({"version":1,"sessions":{
            "ses_a":{"project_root":root.0,"enrolled_at_ms":first["enrollment"]["enrolled_at_ms"]},
            "ses_b":{"project_root":root.0,"enrolled_at_ms":second["enrollment"]["enrolled_at_ms"]}}})
    );
    let unenroll = "harness.user_session.unenroll";
    assert_eq!(
        op(&manager, operator(), unenroll, json!({"session":"ses_a"})).await,
        json!({"ok":true,"removed":true})
    );
    assert_eq!(
        op(&manager, operator(), unenroll, json!({"session":"ses_a"})).await,
        json!({"ok":true,"removed":false})
    );
    assert_eq!(
        read_json(&files(&root.0).join(ENROLLED_FILE))["sessions"]
            .as_object()
            .unwrap()
            .keys()
            .collect::<Vec<_>>(),
        ["ses_b"]
    );
    // List also accepts no params at all.
    let request: Request =
        serde_json::from_value(json!({"method":"harness.user_session.list"})).unwrap();
    let bare = dispatch_live_as(request, Some("caller"), operator().as_ref(), &manager)
        .await
        .unwrap();
    assert_eq!(bare["sessions"].as_array().unwrap().len(), 1);
    manager.shutdown().await;
}

#[tokio::test]
async fn only_the_operator_and_prefrontal_core_may_manage_enrollments() {
    let root = Scratch(scratch::scratch("user-bridge-callers"));
    let manager = manager(&root.0, user_config(&root.0));
    let refused = json!({"ok":false,"error":"caller_not_permitted"});
    for caller in [
        None,
        Some(Principal::Reserved {
            module_id: "magic-context".into(),
        }),
    ] {
        for (method, params) in [
            (
                "harness.user_session.enroll",
                enroll_params("ses_a", &root.0, "carrier"),
            ),
            ("harness.user_session.unenroll", json!({"session":"ses_a"})),
            ("harness.user_session.list", json!({})),
        ] {
            assert_eq!(
                op(&manager, caller.clone(), method, params).await,
                refused,
                "{caller:?} {method}"
            );
        }
    }
    assert_eq!(
        op(&manager, None, "harness.user_session.list", json!({})).await,
        refused
    );
    assert!(
        read_json(&files(&root.0).join(ENROLLED_FILE))["sessions"]
            .as_object()
            .unwrap()
            .is_empty(),
        "a refused caller changed the enrollments"
    );
    for caller in [Principal::Direct, prefrontal()] {
        let listed = op(
            &manager,
            Some(caller),
            "harness.user_session.list",
            json!({}),
        )
        .await;
        assert_eq!(listed, json!({"ok":true,"sessions":[]}));
    }
    manager.shutdown().await;
}

/// The caller check reads the principal the daemon stamped on the route binding, which
/// the module's wire loop passes through; a principal claimed in the body is not a field.
#[tokio::test]
async fn the_wire_loop_passes_the_daemon_stamped_principal() {
    use subc_protocol::{Flags, Frame, FrameType, Priority};
    use subc_transport::write_frame;
    let root = Scratch(scratch::scratch("user-bridge-wire"));
    let (store, ledger) = crate::tests::open(&root.0.join("store.sqlite"));
    let manager = Arc::new(
        crate::opencode::Manager::new_with_store(
            user_config(&root.0),
            root.0.join("data"),
            ledger.clone(),
            Arc::new(NullCore),
            Arc::new(Health::default()),
            Some(store),
        )
        .unwrap(),
    );
    let (mut daemon, mut reader) = tokio::io::duplex(64 * 1024);
    let (tx, mut replies) = tokio::sync::mpsc::channel(64);
    let served = manager.clone();
    let serve = tokio::spawn(async move {
        crate::wire::serve_with_manager(
            &mut reader,
            &tx,
            Some(ledger),
            Arc::new(Health::default()),
            Some(served),
        )
        .await
    });
    async fn rpc(
        daemon: &mut tokio::io::DuplexStream,
        replies: &mut tokio::sync::mpsc::Receiver<Frame>,
        channel: u16,
        corr: u64,
        body: Value,
    ) -> Value {
        let epoch = if channel == 0 { 0 } else { 7 };
        let frame = Frame::build(
            FrameType::Request,
            Flags::new(false, Priority::Interactive, false),
            channel,
            epoch,
            corr,
            serde_json::to_vec(&body).unwrap(),
        )
        .unwrap();
        write_frame(daemon, &frame).await.unwrap();
        let reply = tokio::time::timeout(std::time::Duration::from_secs(10), replies.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(reply.header.corr, corr);
        serde_json::from_slice(&reply.body).unwrap()
    }
    for (corr, channel, principal) in [
        (1, 3, json!({"kind":"direct"})),
        (2, 4, json!({"kind":"reserved","module_id":"magic-context"})),
    ] {
        rpc(&mut daemon, &mut replies, 0, corr, json!({"op":"route.bind","route_channel":channel,"epoch":7,"target":{"kind":"management_surface","module_id":crate::MODULE_ID},"identity":{"project_root":root.0,"harness":"opencode","session":"management"},"principal":principal})).await;
    }
    let enroll = json!({"method":"harness.user_session.enroll","params":enroll_params("ses_a", &root.0, "carrier")});
    let other = rpc(&mut daemon, &mut replies, 4, 3, enroll.clone()).await;
    assert_eq!(
        other["result"]["error"], "caller_not_permitted",
        "magic-context was let enroll: {other}"
    );
    let direct = rpc(&mut daemon, &mut replies, 3, 4, enroll).await;
    assert_eq!(direct["result"]["ok"], true, "{direct}");
    drop(daemon);
    let _ = serve.await;
    manager.shutdown().await;
}

#[tokio::test]
async fn enrolled_session_with_its_root_is_bridged_with_the_launch_binding() {
    let f = fixture("user-admit-bridged");
    f.enroll("ses_a", &f.project, "carrier");
    let reply = admit(&f.bridge.url, &f.secret, "ses_a", &f.project).await;
    assert_eq!(reply.status, StatusCode::OK);
    let body = reply.json();
    let mut keys: Vec<_> = body.as_object().unwrap().keys().cloned().collect();
    keys.sort();
    assert_eq!(keys, ["binding", "decision", "session_token"], "{body}");
    assert_eq!(body["decision"], "bridged");
    let token = body["session_token"].as_str().unwrap();
    assert!(token.len() == 64 && token.bytes().all(|b| b.is_ascii_hexdigit()));
    assert_ne!(token, f.secret);
    // The binding is the one a module-launched OpenCode 1 session with the same
    // Magic Context lane, session and project root receives.
    let launch = f
        .bridge
        .launch_with_magic_context(Some(MagicContextLaunch {
            project_root: f.project.clone(),
            ..mc_launch(&f.root.0)
        }))
        .unwrap();
    let mut launched = envelope("ses_a", "1");
    launched["plugin_version"] = json!("0.1.0");
    launched["opencode_version"] = json!(VERSION);
    launched["capabilities"] = crate::lanes::Lane::V1.admission_capabilities(false, true);
    let prepared = bridge_post(&f.bridge.url, &launch.token, "/bridge/v2/admit", launched)
        .await
        .json();
    assert_eq!(prepared["decision"], "prepare", "{prepared}");
    assert_eq!(body["binding"], prepared["magic_context"]);
    assert_eq!(body["binding"]["harness"], "opencode");
    assert_eq!(body["binding"]["session"], "ses_a");
    assert_eq!(body["binding"]["project_root"], json!(f.project));
    // A restarted plugin admits again and keeps its session's token.
    let again = admit(&f.bridge.url, &f.secret, "ses_a", &f.project)
        .await
        .json();
    assert_eq!(again["session_token"], body["session_token"]);
    // The ready report answers with the existing allow decision.
    let mut ready = envelope("ses_a", "2");
    ready["ready"] = json!(true);
    ready["last_failure"] = Value::Null;
    let ready = bridge_post(
        &f.bridge.url,
        token,
        "/bridge/v2/magic-context/ready",
        ready,
    )
    .await;
    assert_eq!(ready.status, StatusCode::OK);
    assert_eq!(ready.json()["decision"], "allow");
}

#[tokio::test]
async fn a_session_that_is_not_enrolled_is_told_so() {
    let f = fixture("user-admit-not-enrolled");
    f.enroll("ses_a", &f.project, "carrier");
    let reply = admit(&f.bridge.url, &f.secret, "ses_other", &f.project).await;
    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(
        reply.json(),
        json!({"decision":"not_enrolled"}),
        "a session that is not enrolled was admitted"
    );
    assert!(f.bridge.user_relay_diagnostics("ses_other").is_none());
}

#[tokio::test]
async fn wrong_secret_malformed_body_and_another_root_are_refused_by_name() {
    let f = fixture("user-admit-refusals");
    f.enroll("ses_a", &f.project, "carrier");
    let other = f.root.0.join("other");
    fs::create_dir_all(&other).unwrap();
    let good = json!({"session":"ses_a","project_root":f.project,"opencode_version":VERSION});
    let send = |bearer: Option<String>, body: Vec<u8>| {
        let url = f.bridge.url.clone();
        async move { http(&url, ADMIT, bearer.as_deref(), &json_headers(), body).await }
    };
    let unauthorized = json!({"error":"user_bridge_unauthorized"});
    for bearer in [
        None,
        Some("0".repeat(64)),
        Some(format!("{}0", &f.secret[1..])),
    ] {
        let reply = send(bearer, good.to_string().into_bytes()).await;
        assert_eq!(
            (reply.status, reply.json()),
            (StatusCode::UNAUTHORIZED, unauthorized.clone())
        );
    }
    // A large body with the wrong secret is read before the refusal, so the plugin sees
    // the named refusal rather than a reset connection.
    let reply = send(Some("wrong".into()), vec![b' '; 512 * 1024]).await;
    assert_eq!(reply.json(), unauthorized);
    let invalid = json!({"error":"invalid_request"});
    for body in [
        b"not json".to_vec(),
        json!({"session":"ses_a","project_root":f.project})
            .to_string()
            .into_bytes(),
        json!({"session":"ses_a","project_root":f.project,"opencode_version":VERSION,"extra":1})
            .to_string()
            .into_bytes(),
        json!({"session":"ses_a","project_root":"project","opencode_version":VERSION})
            .to_string()
            .into_bytes(),
        json!({"session":"","project_root":f.project,"opencode_version":VERSION})
            .to_string()
            .into_bytes(),
    ] {
        let reply = send(Some(f.secret.clone()), body).await;
        assert_eq!(
            (reply.status, reply.json()),
            (StatusCode::BAD_REQUEST, invalid.clone())
        );
    }
    let old = json!({"session":"ses_a","project_root":f.project,"opencode_version":"1.17.0"});
    let reply = send(Some(f.secret.clone()), old.to_string().into_bytes()).await;
    assert_eq!(
        reply.json(),
        json!({"error":"opencode_version_unsupported"})
    );
    let reply = admit(&f.bridge.url, &f.secret, "ses_a", &other).await;
    assert_eq!(
        (reply.status, reply.json()),
        (
            StatusCode::FORBIDDEN,
            json!({"error":"project_root_mismatch"})
        )
    );
    assert!(
        f.bridge.user_relay_diagnostics("ses_a").is_none(),
        "a refused admission issued a token"
    );
}

#[tokio::test]
async fn the_project_root_matches_by_resolved_path() {
    let f = fixture("user-admit-resolved-root");
    let alias = f.root.0.join("alias");
    std::os::unix::fs::symlink(&f.project, &alias).unwrap();
    let other = f.root.0.join("other");
    fs::create_dir_all(&other).unwrap();
    f.enroll("ses_link", &f.project, "carrier");
    let linked = admit(&f.bridge.url, &f.secret, "ses_link", &alias).await;
    assert_eq!(linked.json()["decision"], "bridged", "{}", linked.json());
    // On macOS the temp folder is reached through /var while it resolves to
    // /private/var; elsewhere the resolved spelling is the same one.
    f.enroll("ses_resolved", &f.project, "carrier");
    let resolved = admit(
        &f.bridge.url,
        &f.secret,
        "ses_resolved",
        &f.project.canonicalize().unwrap(),
    )
    .await;
    assert_eq!(resolved.json()["decision"], "bridged");
    f.enroll("ses_enrolled_alias", &alias, "carrier");
    let reverse = admit(&f.bridge.url, &f.secret, "ses_enrolled_alias", &f.project).await;
    assert_eq!(reverse.json()["decision"], "bridged");
    let different = admit(&f.bridge.url, &f.secret, "ses_enrolled_alias", &other).await;
    assert_eq!(different.json(), json!({"error":"project_root_mismatch"}));
    assert!(same_root_for_tests(&f.project, &alias));
    assert!(!same_root_for_tests(&f.project, &other));
    assert!(!same_root_for_tests(&f.project, Path::new("project")));
}
fn same_root_for_tests(enrolled: &Path, requested: &Path) -> bool {
    crate::bridge::same_root_for_tests(enrolled, requested)
}

#[tokio::test]
async fn a_session_token_acts_only_for_its_own_session_and_endpoints() {
    let f = fixture("user-token-scope");
    let a = f.admitted("ses_a", "carrier").await;
    let b = f.admitted("ses_b", "carrier").await;
    assert_ne!(a, b);
    // A's token cannot reach B's relay route.
    let crossed = mc_request(
        &f.bridge.url,
        &a,
        "ses_b",
        &f.project,
        "00000000-0000-4000-8000-000000000001",
    )
    .await;
    assert_eq!(
        crossed.status,
        StatusCode::UNAUTHORIZED,
        "a session token acted for another session"
    );
    assert_eq!(crossed.json(), json!({"error":"not_admitted"}));
    assert!(
        f.fake.opened.lock().unwrap().is_empty(),
        "a crossed token opened a route"
    );
    let mut ready = envelope("ses_b", "2");
    ready["ready"] = json!(true);
    ready["last_failure"] = Value::Null;
    let crossed = bridge_post(&f.bridge.url, &a, "/bridge/v2/magic-context/ready", ready).await;
    assert_eq!(crossed.status, StatusCode::UNAUTHORIZED);
    let mut check_in = envelope("ses_b", "3");
    check_in["host_instance"] = json!("00000000-0000-4000-8000-0000000000aa");
    check_in["event"] = Value::Null;
    let crossed = bridge_post(
        &f.bridge.url,
        &a,
        "/bridge/v2/historian/check-in",
        check_in.clone(),
    )
    .await;
    assert_eq!(crossed.status, StatusCode::UNAUTHORIZED);
    // A user-bridge token is refused by name on endpoints outside its set, even for its
    // own session.
    let mut hook = envelope("ses_a", "4");
    hook["hook"] = json!("experimental.chat.messages.transform");
    hook["payload"] = json!({"message_ids":["m"],"message_count":1});
    let mut observe = envelope("ses_a", "5");
    observe["hook"] = json!("event");
    observe["sequence"] = json!(1);
    observe["payload"] = json!({});
    let mut admit_v2 = envelope("ses_a", "6");
    admit_v2["plugin_version"] = json!("0.1.0");
    for (path, body) in [
        ("/bridge/v2/hook", hook),
        ("/bridge/v2/observe", observe),
        ("/bridge/v2/admit", admit_v2),
        ("/bridge/v2/notice", envelope("ses_a", "7")),
        ("/bridge/v2/native-tools/catalog", envelope("ses_a", "8")),
        ("/bridge/v2/dreamer/check-in", envelope("ses_a", "9")),
        ("/bridge/v2/ui/events", envelope("ses_a", "10")),
    ] {
        let reply = bridge_post(&f.bridge.url, &a, path, body).await;
        assert_eq!(
            (reply.status, reply.json()),
            (
                StatusCode::FORBIDDEN,
                json!({"error":"user_bridge_endpoint_refused"})
            ),
            "{path}"
        );
    }
    // The historian check-in is one of the endpoints a user-bridge token may call. This
    // fixture configures no historian journal, so the check-in handler itself answers
    // `historian_unavailable` instead of the bridge's `user_bridge_endpoint_refused`.
    check_in["session_id"] = json!("ses_a");
    let own = bridge_post(&f.bridge.url, &a, "/bridge/v2/historian/check-in", check_in).await;
    assert_eq!(own.json(), json!({"error":"historian_unavailable"}));
    // The endpoint secret is not a session token.
    let secret = mc_request(
        &f.bridge.url,
        &f.secret,
        "ses_a",
        &f.project,
        "00000000-0000-4000-8000-000000000002",
    )
    .await;
    assert_eq!(secret.status, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn the_relay_opens_lazily_and_only_under_the_enrolled_scope() {
    let f = fixture("user-relay-scope");
    let token = f.admitted("ses_a", "user-carrier").await;
    assert!(
        f.fake.opened.lock().unwrap().is_empty(),
        "admission opened a route eagerly"
    );
    f.fake.push(Answer::Bytes(b"first".to_vec()));
    f.fake.push(Answer::Bytes(b"second".to_vec()));
    for (index, expected) in [b"first".as_slice(), b"second".as_slice()]
        .into_iter()
        .enumerate()
    {
        let reply = mc_request(
            &f.bridge.url,
            &token,
            "ses_a",
            &f.project,
            &format!("00000000-0000-4000-8000-{index:012}"),
        )
        .await;
        assert_eq!(reply.status, StatusCode::OK);
        assert_eq!(reply.headers["x-thalamus-mc-source"], "answer");
        assert_eq!(reply.body, expected);
    }
    let opened = f.fake.opened.lock().unwrap().clone();
    assert_eq!(
        opened,
        [(
            scope("user-carrier"),
            f.project.clone(),
            "opencode".to_owned(),
            "ses_a".to_owned()
        )],
        "one route, under the enrolled scope"
    );
    let cancel = http(
        &f.bridge.url,
        "/bridge/v2/mc/cancel",
        Some(&token),
        &[
            ("x-thalamus-session", "ses_a".into()),
            (
                "x-thalamus-request-id",
                "00000000-0000-4000-8000-000000000009".into(),
            ),
        ],
        vec![],
    )
    .await;
    assert_eq!(cancel.json(), json!({"accepted":true}));
}

#[tokio::test]
async fn a_refused_route_is_recorded_and_answers_relay_unavailable() {
    let f = fixture("user-relay-refused");
    *f.fake.refuse_open.lock().unwrap() =
        br#"{"code":"scope_not_carrier","message":"PRIVATE detail"}"#.to_vec();
    let token = f.admitted("ses_a", "not-a-carrier").await;
    let reply = mc_request(
        &f.bridge.url,
        &token,
        "ses_a",
        &f.project,
        "00000000-0000-4000-8000-000000000001",
    )
    .await;
    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(
        reply.json(),
        json!({"source":"relay","code":"relay_unavailable"})
    );
    assert_eq!(f.fake.opened.lock().unwrap()[0].0, scope("not-a-carrier"));
    let diagnostics = f.bridge.user_relay_diagnostics("ses_a").unwrap();
    assert_eq!(diagnostics["failure_count"], 1);
    assert_eq!(diagnostics["last_failure"]["reason"], "route_open_refused");
    assert_eq!(
        diagnostics["last_failure"]["upstream_code"],
        "scope_not_carrier"
    );
}

#[tokio::test]
async fn unenroll_revokes_the_session_token() {
    let root = Scratch(scratch::scratch("user-bridge-revoke"));
    let project = root.0.join("project");
    fs::create_dir_all(&project).unwrap();
    let manager = manager(&root.0, user_config(&root.0));
    let endpoint = read_json(&files(&root.0).join(ENDPOINT_FILE));
    let (url, secret) = (
        endpoint["url"].as_str().unwrap(),
        endpoint["secret"].as_str().unwrap(),
    );
    let enrolled = op(
        &manager,
        Some(Principal::Direct),
        "harness.user_session.enroll",
        enroll_params("ses_a", &project, "carrier"),
    )
    .await;
    assert_eq!(enrolled["ok"], true);
    let admitted = admit(url, secret, "ses_a", &project).await.json();
    let token = admitted["session_token"].as_str().unwrap();
    let mut ready = envelope("ses_a", "1");
    ready["ready"] = json!(true);
    ready["last_failure"] = Value::Null;
    let live = bridge_post(url, token, "/bridge/v2/magic-context/ready", ready.clone()).await;
    assert_eq!(live.json()["decision"], "allow");
    op(
        &manager,
        Some(Principal::Direct),
        "harness.user_session.unenroll",
        json!({"session":"ses_a"}),
    )
    .await;
    let revoked = bridge_post(url, token, "/bridge/v2/magic-context/ready", ready).await;
    assert_eq!(revoked.status, StatusCode::UNAUTHORIZED);
    let readmitted = admit(url, secret, "ses_a", &project).await.json();
    assert_eq!(readmitted, json!({"decision":"not_enrolled"}));
    manager.shutdown().await;
}

#[tokio::test]
async fn a_disabled_user_bridge_refuses_admission_and_management_by_name() {
    let root = Scratch(scratch::scratch("user-bridge-disabled"));
    let mut config = user_config(&root.0);
    config.user_bridge.enabled = false;
    // With the user bridge off, the configuration check refuses a config naming no
    // harness at all, so name a module-launched OpenCode (never started by this test).
    config.executable = root.0.join("opencode");
    config.plugin = root.0.join("plugin.mjs");
    fs::write(
        &config.plugin,
        "export default async function() { return {} }",
    )
    .unwrap();
    let manager = manager(&root.0, config);
    assert!(!files(&root.0).exists(), "a disabled bridge wrote files");
    let listed = op(
        &manager,
        Some(Principal::Direct),
        "harness.user_session.list",
        json!({}),
    )
    .await;
    assert_eq!(listed, json!({"ok":false,"error":"user_bridge_disabled"}));
    let bridge = Bridge::start(Arc::new(Health::default())).unwrap();
    let reply = admit(&bridge.url, "anything", "ses_a", &root.0).await;
    assert_eq!(
        (reply.status, reply.json()),
        (
            StatusCode::NOT_FOUND,
            json!({"error":"user_bridge_disabled"})
        )
    );
    manager.shutdown().await;
}

/// The previous module build migrates only the namespaces it knows and ignores this one,
/// so it still opens a store this build wrote enrollments to.
#[test]
fn a_build_without_the_user_bridge_still_opens_the_store() {
    let root = Scratch(scratch::scratch("user-bridge-older-build"));
    let path = root.0.join("store.sqlite");
    {
        let (store, _) = crate::tests::open(&path);
        crate::ledger_ui::Outbox::open(store.clone()).unwrap();
        let enrollments = Enrollments::open(store.clone()).unwrap();
        enrollments
            .enroll(Enrollment {
                session: "ses_a".into(),
                harness: OpenHarness::Opencode,
                project_root: "/project".into(),
                scope: scope("carrier"),
                enrolled_at_ms: 1,
            })
            .unwrap();
    }
    // What the older build runs at start-up: its ledger and UI chains, nothing else.
    let (store, _) = crate::tests::open(&path);
    for (namespace, migrations, expected) in [
        (
            thalamus_harness::ledger::HARNESS_LEDGER_NAMESPACE,
            thalamus_harness::ledger::MIGRATIONS,
            thalamus_harness::ledger::MIGRATION_VERSION,
        ),
        (
            crate::ledger_ui::NAMESPACE,
            crate::ledger_ui::MIGRATIONS,
            crate::ledger_ui::MIGRATION_VERSION,
        ),
    ] {
        let outcome = store.migrate(namespace, migrations).unwrap();
        assert_eq!(
            (outcome.applied, outcome.recorded),
            (0, expected),
            "{namespace}"
        );
        assert!(!outcome.store_ahead(), "{namespace}");
    }
    crate::ledger_ui::Outbox::open(store.clone()).unwrap();
    assert_ne!(
        NAMESPACE,
        thalamus_harness::ledger::HARNESS_LEDGER_NAMESPACE
    );
    assert_ne!(NAMESPACE, crate::ledger_ui::NAMESPACE);
    let outcome = store.migrate(NAMESPACE, MIGRATIONS).unwrap();
    assert_eq!((outcome.applied, outcome.recorded), (0, MIGRATION_VERSION));
    let enrollments = Enrollments::open(store).unwrap();
    assert_eq!(enrollments.list().unwrap()[0].session, "ses_a");
    assert!(
        crate::cli::migration_chains().contains(&format!("\"{NAMESPACE}\":{MIGRATION_VERSION}"))
    );
}

#[test]
fn a_newer_user_bridge_schema_is_refused_by_name() {
    let root = Scratch(scratch::scratch("user-bridge-ahead"));
    let (store, _) = crate::tests::open(&root.0.join("store.sqlite"));
    store
        .migrate(
            NAMESPACE,
            &[
                Migration {
                    version: 1,
                    statements: MIGRATIONS[0].statements,
                },
                Migration {
                    version: 2,
                    statements: "CREATE TABLE future_user_bridge(value TEXT);",
                },
            ],
        )
        .unwrap();
    assert_eq!(
        Enrollments::open(store).err().unwrap().to_string(),
        "harness_user_bridge_schema_ahead"
    );
}

#[tokio::test]
async fn permanent_delete_refuses_operator_history_without_leaking_enrollment() {
    let root = Scratch(scratch::scratch("user-delete-refused"));
    let manager = manager(&root.0, user_config(&root.0));
    assert_eq!(
        op(
            &manager,
            Some(prefrontal()),
            "harness.user_session.enroll",
            enroll_params("operator-session", &root.0, "agent")
        )
        .await["ok"],
        true
    );
    let params = json!({"session":"operator-session"});
    assert_eq!(
        op(
            &manager,
            Some(prefrontal()),
            "harness.delete",
            params.clone()
        )
        .await,
        json!({"ok":false,"error":"unsupported_user_session"})
    );
    assert_eq!(
        op(&manager, None, "harness.delete", params).await,
        json!({"ok":false,"error":"not_admitted"})
    );
    assert_eq!(
        op(
            &manager,
            Some(prefrontal()),
            "harness.user_session.list",
            json!({})
        )
        .await["sessions"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    manager.shutdown().await;
}
