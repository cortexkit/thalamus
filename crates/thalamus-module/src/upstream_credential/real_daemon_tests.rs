//! The clients run inside a daemon-supervised test process named thalamus, so
//! successful reads prove reserved attestation rather than a direct-client shortcut.

use super::*;
use cortexkit_test_support::ckdev_binary;
use std::{
    path::{Path, PathBuf},
    time::Duration,
};
use subc_client_rs::{
    serve_with, BindDecision, HandlerOutcome, ModuleHandler, RequestCtx, RouteBindRequest,
};
use subc_protocol::{
    manifest::{
        build_provenance_from_source, BuildGitShaSource, Concurrency, ManagementOperation,
        ManagementOperationKind, ModuleManifest, ProviderRole, TrustTier,
    },
    Principal,
};

#[path = "../../tests/support/codex_conformance.rs"]
mod codex_conformance;

#[test]
fn codex_startup_rejects_unsafe_configuration_before_opening_a_listener() {
    let executable = ckdev_binary(env!("CARGO_BIN_EXE_ck-thalamus"));
    codex_conformance::assert_unsafe_startup_refused(executable);
}
#[path = "../../tests/common/mod.rs"]
mod common;
#[path = "../../tests/support/pinned_daemon.rs"]
mod pinned_daemon;

struct FixtureService {
    role: String,
    vault: FakeVault,
    routing: FakeRouting,
    result: PathBuf,
    connection: PathBuf,
    principal_routes: Mutex<std::collections::HashSet<(u16, u32)>>,
}
#[async_trait]
impl ModuleHandler for FixtureService {
    async fn on_bind(&self, req: &RouteBindRequest) -> BindDecision {
        if matches!(req.principal.as_ref(),Some(Principal::Reserved {module_id}) if module_id == "thalamus" || (module_id == "thalamus-harness" && std::env::var_os("CREDENTIAL_CODEX_CONFORMANCE").is_some()))
        {
            self.principal_routes
                .lock()
                .unwrap()
                .insert((req.handle.channel, req.handle.epoch));
        }
        BindDecision::accept()
    }
    async fn on_hello_ack(&self, _: &subc_protocol::ModuleHelloAckBody) {
        if self.role == "thalamus-harness" {
            if std::env::var_os("CREDENTIAL_CODEX_CONFORMANCE").is_some() {
                let connection = self.connection.clone();
                let rig = self.result.parent().unwrap().to_owned();
                tokio::spawn(codex_conformance::bridge(connection, rig));
                return;
            }
            let connection = self.connection.clone();
            let result = self.result.clone();
            let scenario = tokio::spawn(async move {
                gateway_scenarios(connection, result.parent().unwrap().to_owned()).await;
            });
            let result = self.result.clone();
            tokio::spawn(async move {
                if scenario.await.is_ok() {
                    std::fs::write(result, b"gateway lifecycle passed").unwrap();
                } else {
                    std::fs::write(
                        result.with_extension("failed"),
                        b"gateway scenario failed; inspect harness fixture stderr",
                    )
                    .unwrap();
                }
            });
        }
        if self.role == "thalamus" {
            let connection = self.connection.clone();
            let result = self.result.clone();
            tokio::spawn(async move {
                live_scenarios(&connection, result.parent().unwrap()).await;
                std::fs::write(result, b"all credential scenarios passed").unwrap();
            });
        }
    }
    async fn handle(&self, ctx: RequestCtx, body: Vec<u8>) -> HandlerOutcome {
        if !self
            .principal_routes
            .lock()
            .unwrap()
            .contains(&(ctx.route_handle().channel, ctx.route_handle().epoch))
        {
            return HandlerOutcome::Error {
                code: "unauthorized".into(),
                message: "reserved thalamus required".into(),
            };
        }
        let req: Value = serde_json::from_slice(&body).unwrap();
        if std::env::var_os("CREDENTIAL_GATEWAY_RIG").is_some() {
            self.vault
                .clock
                .0
                .store(upstream_credential::WallClock.now_ms(), Ordering::SeqCst);
        }
        let reply = if self.role == "claustrum" {
            self.vault.reply(req)
        } else {
            self.routing.reply(req)
        };
        HandlerOutcome::Response(serde_json::to_vec(&reply).unwrap())
    }
}
fn manifest(role: &str) -> ModuleManifest {
    let ops: &[&str] = match role {
        "claustrum" => &[
            "credential.list_scoped",
            "credential.get_scoped",
            "credential.report_auth_failure",
            "test.stats",
            "test.advance",
            "test.codex",
        ],
        "prefrontal-routing" => &[
            "route.account_for",
            "route.account_observe",
            "test.stats",
            "test.codex",
        ],
        _ => &["test.status"],
    };
    ModuleManifest::builder(role, "0.0.0")
        .trust_tier(Some(TrustTier::FirstParty))
        .provides(vec![ProviderRole::ManagementSurface {
            operations: ops
                .iter()
                .map(|name| ManagementOperation {
                    name: (*name).into(),
                    kind: ManagementOperationKind::Query,
                    description: None,
                })
                .collect(),
            config_schema: json!({"type":"object"}),
            observability: vec![],
            identity_scope: vec![],
            concurrency: Concurrency::StatelessParallel,
        }])
        .provenance(Some(
            build_provenance_from_source(BuildGitShaSource::NeverDerived, None, None).unwrap(),
        ))
        .build()
}

#[tokio::test]
#[ignore = "entry point only for a private daemon-supervised fixture process"]
async fn credential_fixture_module() {
    let Ok(role) = std::env::var("CREDENTIAL_FIXTURE_ROLE") else {
        return;
    };
    let rig = PathBuf::from(std::env::var_os("CREDENTIAL_FIXTURE_RIG").unwrap());
    let connection = rig.join("runtime/subc-connection.json");
    let vault = FakeVault::default();
    if std::env::var_os("CREDENTIAL_CODEX_CONFORMANCE").is_some() {
        vault.codex.store(true, Ordering::SeqCst);
        vault.bump_on_report.store(true, Ordering::SeqCst);
    }
    serve_with(
        &connection,
        manifest(&role),
        FixtureService {
            role,
            vault,
            routing: FakeRouting::default(),
            result: rig.join("complete"),
            connection: connection.clone(),
            principal_routes: Mutex::default(),
        },
    )
    .await
    .unwrap();
}

async fn live_scenarios(connection: &Path, rig: &Path) {
    let clock = Arc::new(TestClock::default());
    let resolver = Arc::new(ClaustrumCredentialResolver::with_live_consumer_identity(
        connection.to_owned(),
        rig.to_owned(),
        "thalamus".into(),
    ));
    let vault = Arc::new(VaultClient::new(resolver, clock.clone(), true, 120000));
    let transport = Arc::new(
        upstream_credential::routing::LiveRoutingTransport::connect(
            connection,
            rig.to_owned(),
            upstream_credential::AttestedIdentity::from_environment().unwrap(),
        )
        .await
        .unwrap(),
    );
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        if vault.roster().await.is_ok() {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "fake vault not reachable under reserved identity"
        );
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    let routing = Arc::new(
        RoutingClient::new(
            transport.clone(),
            vault.clone(),
            clock.clone(),
            rig.join("bindings.json"),
        )
        .unwrap(),
    );
    let registry = registry(vault.clone(), routing.clone(), clock.clone());
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        if registry
            .register(registration("live-session"))
            .await
            .is_ok()
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "fake routing not reachable under reserved identity"
        );
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    let mut request = prepare(&registry, "live-session", None).await;
    assert_eq!(request.binding().account_id, "a");
    assert!(
        request.headers().unwrap()["authorization"].as_bytes()
            == format!("Bearer {SECRET}").as_bytes()
    );
    drop(request);
    request = prepare(&registry, "live-session", Some("subagent")).await;
    assert_eq!(request.binding().account_id, "a");
    assert_eq!(
        registry
            .reread_after_401(&mut request, "/v1/messages", BODY)
            .await,
        Err(CredentialError::VersionUnchanged)
    );
    assert!(request.headers().is_err());
    drop(request);
    let stats = live_call(
        connection,
        rig,
        "claustrum",
        json!({"method":"test.stats","params":{}}),
    )
    .await;
    assert_eq!(stats["result"]["gets"], 2);
    assert_eq!(stats["result"]["reports"], 1);
    // The failed authentication retry evicted the old request's lease. Use a
    // separate session to exercise routing without reviving that rejected request.
    registry.register(registration("live-move")).await.unwrap();
    let mut moving = prepare(&registry, "live-move", None).await;
    let admission = routing
        .admit(moving.binding(), "claude-fixture", 100)
        .await
        .unwrap();
    let exhausted = AttemptClassification::AccountLimit {
        reset_at_ms: Some(3600000),
    };
    routing
        .observe_response(
            report(
                moving.binding(),
                &admission,
                ReportKind::Attempt,
                exhausted,
                clock.as_ref(),
            ),
            &quota("1.0"),
            FrameOrigin::Local,
        )
        .await
        .unwrap();
    let rows = vault.roster().await.unwrap();
    assert_eq!(
        routing
            .select("live-move", "claude-fixture", &rows)
            .await
            .unwrap(),
        "oauth-a"
    );
    routing
        .observe_response(
            report(
                moving.binding(),
                &admission,
                ReportKind::Attempt,
                exhausted,
                clock.as_ref(),
            ),
            &quota("1.0"),
            FrameOrigin::Upstream,
        )
        .await
        .unwrap();
    assert!(registry
        .switch_after_limit(
            &mut moving,
            exhausted,
            ReplaySafety::RejectedBeforeDelivery,
            "claude-fixture",
            BODY
        )
        .await
        .unwrap());
    assert_eq!(moving.binding().account_id, "b");
    drop(moving);
    let subagent = prepare(&registry, "live-move", Some("subagent")).await;
    assert_eq!(subagent.binding().account_id, "b");
    let admission = routing
        .admit(subagent.binding(), "claude-fixture", 100)
        .await
        .unwrap();
    routing
        .observe_response(
            report(
                subagent.binding(),
                &admission,
                ReportKind::RunFinished,
                exhausted,
                clock.as_ref(),
            ),
            &quota("1.0"),
            FrameOrigin::Upstream,
        )
        .await
        .unwrap();
    drop(subagent);
    assert_eq!(
        routing.select("live-move", "claude-fixture", &rows).await,
        Err(CredentialError::AllAccountsLimited)
    );
    // A short local authorization lifetime must also apply to credentials with
    // much later token expiry; wall-clock time never extends the read grant.
    live_call(
        connection,
        rig,
        "claustrum",
        json!({"method":"test.advance","params":{"now_ms":700000}}),
    )
    .await;
    clock.0.store(700000, Ordering::SeqCst);
    let renewed = vault.get_scoped("oauth-a", 600000).await.unwrap();
    assert!(renewed.usable_at(clock.now_ms(), 120000));
    assert!(!format!("{renewed:?}").contains(SECRET));
    assert!(!std::fs::read_to_string(rig.join("bindings.json"))
        .unwrap()
        .contains(SECRET));
    routing.flush_reports().await;
    assert!(routing.dropped_reports() == 0);
    codex_live_scenarios(connection, rig).await;
}

async fn codex_live_scenarios(connection: &Path, rig: &Path) {
    for module in ["claustrum", "prefrontal-routing"] {
        live_call(
            connection,
            rig,
            module,
            json!({"method":"test.codex","params":{}}),
        )
        .await;
    }
    let clock = Arc::new(TestClock::default());
    clock.0.store(700000, Ordering::SeqCst);
    let identity = upstream_credential::AttestedIdentity::from_environment().unwrap();
    let listing = upstream_credential::routing::LiveRoutingTransport::connect_for(
        connection,
        rig.to_owned(),
        identity.clone(),
        "claustrum",
        "codex",
    )
    .await
    .unwrap();
    let resolver = Arc::new(ClaustrumCredentialResolver::with_live_consumer_identity(
        connection.to_owned(),
        rig.to_owned(),
        "thalamus".into(),
    ));
    let vault = Arc::new(
        VaultClient::new(resolver, clock.clone(), false, 120000)
            .with_codex_listing(Arc::new(listing)),
    );
    let transport = upstream_credential::routing::LiveRoutingTransport::connect_for(
        connection,
        rig.to_owned(),
        identity,
        "prefrontal-routing",
        "codex",
    )
    .await
    .unwrap();
    let routing = Arc::new(
        RoutingClient::new(
            Arc::new(transport),
            vault.clone(),
            clock.clone(),
            rig.join("codex-bindings.json"),
        )
        .unwrap(),
    );
    let client = upstream_credential::policy::CodexClient::new(
        vault.clone(),
        routing.clone(),
        clock,
        120000,
    );
    let (rows, _) = vault.codex_roster(false).await.unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].plan_tier.as_deref(), Some("pro"));
    client
        .warm_registration("thalamus:codex:registration:digest", "gpt-5.4")
        .await
        .unwrap();
    client
        .bind_registration(
            "thalamus:codex:registration:digest",
            "thalamus:codex:thread",
            "gpt-5.4",
        )
        .await
        .unwrap();
    let before = live_call(
        connection,
        rig,
        "claustrum",
        json!({"method":"test.stats","params":{}}),
    )
    .await;
    let mut dispatch = client
        .begin_conversation("thalamus:codex:thread", "gpt-5.4", br#"{"input":[]}"#)
        .await
        .unwrap();
    assert_eq!(dispatch.access().unwrap().account_id, "a");
    let after = live_call(
        connection,
        rig,
        "claustrum",
        json!({"method":"test.stats","params":{}}),
    )
    .await;
    assert_eq!(before, after, "warm turn must make zero vault calls");
    assert_eq!(
        dispatch
            .response(
                401,
                &HeaderMap::new(),
                Some(br#"{"error":{"message":"Incorrect API key provided: sk-backend"}}"#)
            )
            .await,
        Err(CredentialError::UpstreamTransient)
    );
    let after_sk = live_call(
        connection,
        rig,
        "claustrum",
        json!({"method":"test.stats","params":{}}),
    )
    .await;
    assert_eq!(after, after_sk);
    drop(dispatch);
    routing.flush_reports().await;
    assert_eq!(routing.dropped_reports(), 0);
    assert!(!client.status().await.to_string().contains(SECRET));
    assert!(!std::fs::read_to_string(rig.join("codex-bindings.json"))
        .unwrap()
        .contains(SECRET));
}
async fn live_call(connection: &Path, rig: &Path, module: &str, body: Value) -> Value {
    // Calls the fake modules' test-only `test.*` methods as whichever reserved module
    // this fixture runs as. `AttestedIdentity` accepts only the gateway (`thalamus`),
    // but the Codex conformance fixture runs as `thalamus-harness`, so read the
    // daemon-stamped id and the cached launch nonce directly.
    let module_id = std::env::var("SUBC_MODULE_ID").unwrap();
    assert!(matches!(
        module_id.as_str(),
        "thalamus" | "thalamus-harness"
    ));
    let nonce = subc_os::launch_nonce()
        .unwrap()
        .expect("supervised fixture has a launch nonce")
        .value()
        .to_owned();
    let consumer = subc_client_rs::SubcConsumer::connect(
        connection,
        subc_client_rs::ConsumerOptions::default(),
    )
    .await
    .unwrap();
    let options = subc_client_rs::CallOptions {
        consumer_identity: Some(subc_client_rs::ConsumerIdentity {
            module_id,
            launch_nonce: nonce,
        }),
        ..Default::default()
    };
    let bytes = consumer
        .call(
            subc_protocol::RouteTarget::ManagementSurface {
                module_id: module.into(),
            },
            subc_protocol::BindIdentity::new(rig, "claude-code", "test-stats"),
            serde_json::to_vec(&body).unwrap(),
            options,
        )
        .await
        .unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

struct Daemon {
    child: std::process::Child,
    group: u32,
}
impl Drop for Daemon {
    fn drop(&mut self) {
        // Give the supervisor time to stop its modules before killing it. An
        // immediate kill would bypass its cleanup and leave fixture processes
        // alive after an assertion failure in the test driver.
        let _ = std::process::Command::new("/bin/kill")
            .args(["-TERM", "--", &format!("-{}", self.group)])
            .status();
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while std::time::Instant::now() < deadline {
            if self.child.try_wait().ok().flatten().is_some() {
                return;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        let _ = std::process::Command::new("/bin/kill")
            .args(["-KILL", "--", &format!("-{}", self.group)])
            .status();
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn start_credential_daemon(gateway: bool) -> (Daemon, PathBuf) {
    start_credential_daemon_with_codex(gateway, None)
}

fn start_credential_daemon_with_codex(
    gateway: bool,
    codex_upstream: Option<u16>,
) -> (Daemon, PathBuf) {
    let root = pinned_daemon::subconscious_root();
    let actual = std::process::Command::new("git")
        .args(["-C", root.to_str().unwrap(), "rev-parse", "HEAD"])
        .output()
        .unwrap();
    assert!(actual.status.success());
    assert_eq!(
        String::from_utf8(actual.stdout).unwrap().trim(),
        "668dfbde461d30aa63580dd032c91cf3f1b75f5f"
    );
    let rig = common::unique_temp_dir("credential-real-daemon");
    // Connection-file publication rejects group-writable ancestors. Use the
    // shared private-directory helper rather than inheriting the runner's umask.
    common::create_private_dir_all(&rig).unwrap();
    common::create_private_dir_all(&rig.join("config/cortexkit")).unwrap();
    common::create_private_dir_all(&rig.join("runtime")).unwrap();
    common::create_private_dir_all(&rig.join("data")).unwrap();
    let built = std::env::current_exe().unwrap();
    let exe = cortexkit_test_support::ckdev_binary(&built);
    assert_ne!(
        exe, built,
        "daemon fixture must use the published test copy"
    );
    // cortexkit-test-support publishes its copies under $TMPDIR when that is set,
    // absolute and (on macOS) outside the per-user /var/folders tree, and under
    // /tmp otherwise. The build server sets TMPDIR, so a literal /tmp check would
    // fail there.
    let temp_root = std::env::var_os("TMPDIR")
        .map(std::path::PathBuf::from)
        .filter(|path| {
            path.is_absolute()
                && !(cfg!(target_os = "macos")
                    && (path.starts_with("/var/folders")
                        || path.starts_with("/private/var/folders")))
        })
        .unwrap_or_else(|| std::path::PathBuf::from("/tmp"));
    assert!(
        exe.starts_with(&temp_root),
        "daemon fixture must be under the published-copy root {}",
        temp_root.display()
    );
    assert!(
        !exe.starts_with(built.parent().unwrap()),
        "daemon fixture must not run from the build directory"
    );
    // The daemon appends --subc for module binaries; libtest cannot parse that
    // flag. The wrapper keeps the inherited nonce descriptor across exec and
    // supplies only libtest's entry-point arguments. It executes the published
    // copy: a daemon-disclaimed process on a removable build volume would block
    // on macOS's privacy prompt instead of completing its HELLO.
    let wrapper = rig.join("fixture-module.sh");
    assert!(!exe.to_string_lossy().contains('\''));
    std::fs::write(&wrapper,format!("#!/bin/sh\nexec '{}' --ignored --exact real_daemon_tests::credential_fixture_module --nocapture\n",exe.display())).unwrap();
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o700)).unwrap();
    let mut modules = serde_json::Map::new();
    for role in ["claustrum", "prefrontal-routing", "thalamus"] {
        modules.insert(role.into(),json!({"program":wrapper,"reserved":true,"args":[],"env":{"CREDENTIAL_FIXTURE_ROLE":role,"CREDENTIAL_FIXTURE_RIG":rig}}));
    }
    if gateway {
        for role in ["claustrum", "prefrontal-routing"] {
            modules.get_mut(role).unwrap()["env"]["CREDENTIAL_GATEWAY_RIG"] = json!("1");
        }
        modules.insert("thalamus-harness".into(), json!({"program":wrapper,"reserved":true,"args":[],"env":{"CREDENTIAL_FIXTURE_ROLE":"thalamus-harness","CREDENTIAL_FIXTURE_RIG":rig}}));
        let executable = ckdev_binary(env!("CARGO_BIN_EXE_ck-thalamus"));
        modules.insert("thalamus".into(),json!({"program":executable,"reserved":true,"args":[],"env":{"AIPROXY_UPSTREAM_CREDENTIALS":"1","AIPROXY_UPSTREAM_HTTP":"127.0.0.1:9","AIPROXY_TRANSFORM_TARGET":"","AIPROXY_LISTEN":"127.0.0.1:0","AIPROXY_STATE_DIR":rig.join("gateway/aiproxy-state"),"AIPROXY_CAPTURE_DIR":rig.join("gateway/captures")}}));
    }
    if let Some(port) = codex_upstream {
        for role in ["claustrum", "prefrontal-routing", "thalamus-harness"] {
            modules.get_mut(role).unwrap()["env"]["CREDENTIAL_CODEX_CONFORMANCE"] = json!("1");
        }
        let env = &mut modules.get_mut("thalamus").unwrap()["env"];
        env["AIPROXY_CODEX"] = json!("1");
        env["AIPROXY_CHATGPT_UPSTREAM_HTTP"] = json!(format!("http://127.0.0.1:{port}"));
        env["AIPROXY_UPSTREAM_RESPONSE_HEADER_TIMEOUT_SECS"] = json!("2");
    }
    std::fs::write(
        rig.join("config/cortexkit/subc.jsonc"),
        serde_json::to_vec(&json!({"version":1,"modules":modules})).unwrap(),
    )
    .unwrap();
    let log = std::fs::File::create(rig.join("daemon.log")).unwrap();
    let mut command = std::process::Command::new(cortexkit_test_support::ckdev_binary(
        pinned_daemon::build_ck_subc(),
    ));
    use std::os::unix::process::CommandExt;
    command
        .process_group(0)
        .env("XDG_CONFIG_HOME", rig.join("config"))
        .env("XDG_RUNTIME_DIR", rig.join("runtime"))
        .env("XDG_DATA_HOME", rig.join("data"))
        .env("SUBC_PORT", "0")
        .stdout(log.try_clone().unwrap())
        .stderr(log);
    common::set_test_child_umask(&mut command);
    let child = command.spawn().unwrap();
    let group = child.id();
    (Daemon { child, group }, rig)
}

#[tokio::test]
#[ignore = "requires the pinned Mac private daemon rig"]
async fn credential_real_daemon_reserved_clients() {
    let (daemon, rig) = start_credential_daemon(false);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(90);
    while !rig.join("complete").exists() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "credential driver failed; evidence at {}",
            rig.display()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        common::daemon_has_logged(&rig.join("data")),
        "privacy scan requires an active log sink"
    );
    drop(daemon);
    scan_no_secret(&rig);
    eprintln!(
        "credential real-daemon evidence retained at {}",
        rig.display()
    );
}

#[tokio::test]
#[ignore = "requires the pinned Mac private daemon rig"]
async fn credential_real_daemon_cleanup_after_failure() {
    let (daemon, rig) = start_credential_daemon(false);
    let pid = daemon.child.id();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(90);
    while !rig.join("complete").exists() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "fixture did not start; evidence at {}",
            rig.display()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let children: Value = serde_json::from_slice(
        &std::fs::read(rig.join("data/cortexkit/run/live-children.json")).unwrap(),
    )
    .unwrap();
    let module_pids: Vec<u64> = children["children"]
        .as_array()
        .unwrap()
        .iter()
        .map(|child| child["pid"].as_u64().unwrap())
        .collect();
    assert_eq!(
        module_pids.len(),
        3,
        "cleanup proof must start all three fixtures"
    );
    let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
        let _guard = daemon;
        panic!("synthetic driver assertion failure");
    }));
    assert!(panic.is_err());
    let pids = std::iter::once(u64::from(pid))
        .chain(module_pids)
        .map(|pid| pid.to_string())
        .collect::<Vec<_>>()
        .join(",");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let remaining = std::process::Command::new("ps")
            .args(["-p", &pids, "-o", "pid="])
            .output()
            .unwrap();
        if remaining.stdout.is_empty() {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "failed test left daemon or fixture processes running"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    eprintln!(
        "credential failure-cleanup evidence retained at {}",
        rig.display()
    );
}
fn scan_no_secret(path: &Path) {
    for entry in std::fs::read_dir(path).unwrap().flatten() {
        let path = entry.path();
        if path.is_dir() {
            scan_no_secret(&path);
        } else {
            let bytes = std::fs::read(&path).unwrap();
            assert!(
                !bytes
                    .windows(SECRET.len())
                    .any(|part| part == SECRET.as_bytes()),
                "credential leaked into {}",
                path.display()
            );
        }
    }
}

async fn gateway_scenarios(connection: PathBuf, rig: PathBuf) {
    use thalamus_harness_module::gateway_client::{GatewayClient, LiveGateway};
    let client = LiveGateway::from_environment(connection.clone(), rig.clone()).unwrap();
    let params = json!({"instance_token":"registered-daemon-token","native_session_id":"registered-daemon-session","credential_source":"claustrum","provider":"anthropic","harness":"claude-code","model":"claude-fixture","lifetime_ms":120000});
    tokio::time::timeout(Duration::from_secs(90), async {
        loop {
            if client
                .call("instance.register", params.clone())
                .await
                .is_ok()
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("harness attested registration never succeeded");
    let identity = json!({"instance_token":"registered-daemon-token","native_session_id":"registered-daemon-session"});
    let mut renewal = identity.clone();
    renewal["lifetime_ms"] = json!(120000);
    client
        .call("instance.renew", renewal.clone())
        .await
        .unwrap();
    let mut admission = identity.clone();
    admission["status"] = json!("admitted");
    client
        .call("instance.admission", admission.clone())
        .await
        .unwrap();
    admission["status"] = json!("refused");
    client.call("instance.admission", admission).await.unwrap();
    assert!(client.call("instance.renew", renewal).await.is_err());
    client.call("instance.unregister", identity).await.unwrap();
    let status = client.call("proxy.status", json!({})).await.unwrap();
    assert_eq!(status["upstream_credentials"], "verified_native_shape");
    std::fs::write(
        rig.join("proxy-status.json"),
        serde_json::to_vec(&status).unwrap(),
    )
    .unwrap();
}

#[tokio::test]
#[ignore = "requires the pinned Mac private daemon rig"]
async fn gateway_real_daemon_harness_attested_registration() {
    let (daemon, rig) = start_credential_daemon(true);
    tokio::time::timeout(Duration::from_secs(120), async {
        loop {
            if rig.join("complete.failed").exists() {
                panic!("gateway driver failed; evidence at {}", rig.display());
            }
            if rig.join("complete").exists() {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "gateway registration fixture failed; evidence at {}",
            rig.display()
        )
    });
    // This negative caller runs outside the supervised harness process, where
    // default client options cannot inherit the harness's launch nonce.
    let direct = subc_client_rs::SubcConsumer::connect(
        &rig.join("runtime/subc-connection.json"),
        Default::default(),
    )
    .await
    .unwrap();
    let denied = direct
        .call(
            subc_protocol::RouteTarget::ManagementSurface {
                module_id: "thalamus".into(),
            },
            subc_protocol::BindIdentity::new(rig.clone(), "thalamus-harness", "spoofed"),
            serde_json::to_vec(&json!({"method":"instance.register","params":{}})).unwrap(),
            Default::default(),
        )
        .await
        .unwrap_err();
    assert_eq!(denied.code(), Some("unauthorized_caller"));
    assert!(rig.join("proxy-status.json").exists());
    assert!(
        common::daemon_has_logged(&rig.join("data")),
        "requires active daemon log sink"
    );
    drop(daemon);
    scan_no_secret(&rig);
    eprintln!(
        "gateway attested registration evidence retained at {}",
        rig.display()
    );
}
