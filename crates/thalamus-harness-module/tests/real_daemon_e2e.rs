#![cfg(unix)]
use cortexkit_test_support::ckdev_binary;
use serde_json::{json, Value};
use std::{
    path::PathBuf,
    process::{Command, Stdio},
    time::Duration,
};
use subc_protocol::{BindIdentity, Flags, Frame, FrameType, Priority, RouteTarget};
use subc_transport::{authenticate_client, connection_file, read_frame, write_frame};
use thalamus_harness_module::MODULE_ID;
use tokio::{
    net::TcpStream,
    time::{timeout, Instant},
};
#[path = "../../thalamus-module/tests/support/pinned_daemon.rs"]
mod pinned_daemon;
#[path = "support/scratch.rs"]
mod scratch;

#[path = "support/process.rs"]
mod process;
use process::set_test_child_umask;

mod mc_relay_daemon {
    use super::*;

    #[tokio::test]
    #[ignore = "requires THALAMUS_SUBCONSCIOUS_ROOT at the pinned daemon; supervised harness and fake MC"]
    async fn real_daemon_mc_relay_opens_lazy_scoped_route_and_preserves_bytes() {
        use std::os::unix::{fs::PermissionsExt, process::CommandExt};
        let rig = scratch::scratch("mc-relay-daemon");
        let fixture = ckdev_binary(env!("CARGO_BIN_EXE_harness-native-fixture"));
        let harness = ckdev_binary(env!("CARGO_BIN_EXE_ck-thalamus-harness"));
        let source = pinned_daemon::build_ck_subc();
        let daemon = ckdev_binary(&source);
        for name in [
            "config/cortexkit",
            "runtime",
            "data",
            "home",
            "cache",
            "state",
        ] {
            scratch::create_private_dir_all(&rig.join(name)).unwrap();
        }
        let runtime = rig.join("runtime");
        let scopes = rig.join("scopes.json");
        let binds = rig.join("mc-binds.jsonl");
        let launch = rig.join("launch.json");
        let executable = rig.join("opencode");
        std::fs::write(&executable, include_str!("../../thalamus-harness-opencode/src/host/fake_opencode.py").replace(r#"result = {"id": "ses_fake"}"#, r#"result = {"id": "ses_fake", "directory": self.headers.get("x-opencode-directory")}"#)).unwrap();
        std::fs::set_permissions(&executable, std::fs::Permissions::from_mode(0o700)).unwrap();
        std::fs::write(
            rig.join("options.json"),
            json!({"bridge":true,"launch_evidence":launch}).to_string(),
        )
        .unwrap();
        let plugin = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../opencode-plugin/thalamus/index.mjs");
        let config = rig.join("harness.json");
        std::fs::write(&config, json!({"allowed_roots":[rig],"executable":executable,"plugin":plugin,"mc_relay":{"enabled":true,"connection_file":runtime.join("subc-connection.json")}}).to_string()).unwrap();
        std::fs::write(rig.join("config/cortexkit/subc.jsonc"), json!({"version":1,"scope_authority_owners":["prefrontal-core"],"storage":{"backend":"sqlite","data_home":rig.join("data")},"modules":{
            "prefrontal-core":{"program":fixture,"reserved":true,"args":[],"env":{"FIXTURE_EVIDENCE":scopes}},
            "magic-context":{"program":fixture,"reserved":true,"args":[],"env":{"FIXTURE_EVIDENCE":binds}},
            MODULE_ID:{"program":harness,"reserved":true,"args":[],"env":{"THALAMUS_HARNESS_CONFIG":config}}
        }}).to_string()).unwrap();
        let mut command = Command::new(daemon);
        command
            .process_group(0)
            .current_dir(&rig)
            .env("HOME", rig.join("home"))
            .env("XDG_CONFIG_HOME", rig.join("config"))
            .env("XDG_RUNTIME_DIR", &runtime)
            .env("XDG_DATA_HOME", rig.join("data"))
            .env("XDG_CACHE_HOME", rig.join("cache"))
            .env("XDG_STATE_HOME", rig.join("state"))
            .env("SUBC_PORT", "0")
            .stdout(std::fs::File::create(rig.join("daemon.log")).unwrap())
            .stderr(Stdio::inherit());
        set_test_child_umask(&mut command);
        let child = command.spawn().unwrap();
        let group = child.id();
        let _daemon = Daemon { child, group };
        let connection_path = runtime.join("subc-connection.json");
        wait_for_file(&connection_path).await;
        wait_for_file(&scopes).await;
        let connection = connection_file::read(&connection_path).unwrap();
        let endpoint = &connection.endpoints[0];
        let mut stream = TcpStream::connect((endpoint.host.as_str(), endpoint.port))
            .await
            .unwrap();
        authenticate_client(&mut stream, &connection, Duration::from_secs(2))
            .await
            .unwrap();
        let scope_owner: Value = serde_json::from_slice(&std::fs::read(&scopes).unwrap()).unwrap();
        let deadline = Instant::now() + Duration::from_secs(60);
        let mut corr = 10;
        loop {
            let catalog = rpc(&mut stream, 0, 0, corr, json!({"op":"catalog.list"})).await;
            corr += 1;
            if ["magic-context", MODULE_ID].iter().all(|id| {
                catalog["modules"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|m| m["module_id"] == *id)
            }) {
                break;
            }
            assert!(Instant::now() < deadline, "modules did not register");
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        let route = route_open(&mut stream, &mut corr, json!({"op":"route.open","target":RouteTarget::ManagementSurface {module_id:MODULE_ID.into()},"identity":BindIdentity::new(rig.clone(), "harness-e2e", "mc-test"),"consumer_identity":scope_owner["consumer_identity"]}), deadline).await.unwrap();
        corr += 1;
        let channel = route["route_channel"].as_u64().unwrap() as u16;
        let epoch = route["route_epoch"].as_u64().unwrap() as u32;
        let opened = rpc(&mut stream, channel, epoch, corr, json!({"method":"harness.open","params":{"harness":"opencode","project_root":rig,"scope":{"owner":"reserved:prefrontal-core","ref":"carrier","epoch":1}}})).await;
        assert_eq!(opened["result"]["ok"], true, "{opened}");
        assert!(!binds.exists(), "MC route opened eagerly");
        wait_for_file(&launch).await;
        let launch: Value = serde_json::from_slice(&std::fs::read(&launch).unwrap()).unwrap();
        let address = launch["THALAMUS_BRIDGE_URL"]
            .as_str()
            .unwrap()
            .strip_prefix("http://")
            .unwrap();
        let bytes =
            b"{ \"method\":\"transform.hook\", \"params\":{\"z\":1e0,\"a\":\"\\u0061\"}}\r\n";
        for index in 0..3 {
            let socket = TcpStream::connect(address).await.unwrap();
            let (mut sender, connection) =
                hyper::client::conn::http1::handshake(hyper_util::rt::TokioIo::new(socket))
                    .await
                    .unwrap();
            let task = tokio::spawn(async move {
                let _ = connection.await;
            });
            let deadline = if index == 2 {
                0
            } else {
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_millis()
                    + 5000
            };
            let response = sender
                .send_request(
                    hyper::Request::builder()
                        .method("POST")
                        .uri("/bridge/v2/mc/request")
                        .header("host", address)
                        .header(
                            "authorization",
                            format!(
                                "Bearer {}",
                                launch["THALAMUS_BRIDGE_TOKEN"].as_str().unwrap()
                            ),
                        )
                        .header("content-type", "application/octet-stream")
                        .header("x-thalamus-project-root", rig.to_str().unwrap())
                        .header(
                            "x-thalamus-session",
                            opened["result"]["session"]["native_id"].as_str().unwrap(),
                        )
                        .header(
                            "x-thalamus-request-id",
                            format!("00000000-0000-4000-8000-{index:012}"),
                        )
                        .header("x-thalamus-deadline-ms", deadline.to_string())
                        .body(http_body_util::Full::new(bytes::Bytes::from_static(bytes)))
                        .unwrap(),
                )
                .await
                .unwrap();
            if index != 2 {
                assert_eq!(response.headers()["x-thalamus-mc-source"], "answer");
            }
            use http_body_util::BodyExt;
            let body = response.into_body().collect().await.unwrap().to_bytes();
            if index == 2 {
                assert_eq!(
                    serde_json::from_slice::<Value>(&body).unwrap(),
                    json!({"source":"relay","code":"deadline"})
                );
            } else {
                assert_eq!(body.as_ref(), bytes);
            }
            task.abort();
        }
        let bindings: Vec<Value> = std::fs::read_to_string(&binds)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(bindings.len(), 1, "session must reuse its route");
        assert_eq!(bindings[0]["scope"]["ref"], "carrier");
        assert_eq!(bindings[0]["scope"]["scope_epoch"], 1);
        assert_eq!(bindings[0]["scope"]["owner_authorized"], true);
        assert_eq!(
            bindings[0]["scope"]["owner"],
            json!({"kind":"reserved","module_id":"prefrontal-core"})
        );
        assert_eq!(
            bindings[0]["principal"],
            json!({"kind":"reserved","module_id":"thalamus-harness"})
        );
        assert_eq!(
            std::fs::read(binds.with_extension("bytes")).unwrap(),
            bytes.repeat(2)
        );
        let logs = rig.join("data/cortexkit/thalamus-harness/logs");
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let rendered = std::fs::read_dir(&logs)
                .unwrap()
                .map(|entry| {
                    let path = entry.unwrap().path();
                    assert_eq!(
                        std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
                        0o600
                    );
                    std::fs::read_to_string(path).unwrap()
                })
                .collect::<String>();
            let failures: Vec<_> = rendered
                .lines()
                .filter(|line| line.contains("request_deadline"))
                .collect();
            if !failures.is_empty() {
                assert_eq!(
                    failures.len(),
                    1,
                    "one failed request must produce one record: {rendered}"
                );
                assert!(failures[0].contains("thalamus-harness"), "{rendered}");
                assert!(!rendered.contains(launch["THALAMUS_BRIDGE_TOKEN"].as_str().unwrap()));
                break;
            }
            assert!(
                Instant::now() < deadline,
                "relay failure was not logged in the rig data home"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert_eq!(
            std::fs::metadata(logs).unwrap().permissions().mode() & 0o777,
            0o700
        );
    }
}

mod user_bridge_daemon {
    use super::*;

    /// One POST to the module's bridge listener; returns status, headers and body.
    async fn post(
        address: &str,
        path: &str,
        bearer: &str,
        headers: &[(&str, String)],
        body: Vec<u8>,
    ) -> (hyper::StatusCode, hyper::HeaderMap, Vec<u8>) {
        use http_body_util::BodyExt;
        let socket = TcpStream::connect(address).await.unwrap();
        let (mut sender, connection) =
            hyper::client::conn::http1::handshake(hyper_util::rt::TokioIo::new(socket))
                .await
                .unwrap();
        let task = tokio::spawn(async move {
            let _ = connection.await;
        });
        let mut request = hyper::Request::builder()
            .method("POST")
            .uri(path)
            .header("host", address)
            .header("authorization", format!("Bearer {bearer}"));
        for (name, value) in headers {
            request = request.header(*name, value);
        }
        let response = sender
            .send_request(
                request
                    .body(http_body_util::Full::new(bytes::Bytes::from(body)))
                    .unwrap(),
            )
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
        (status, headers, body)
    }

    /// The operator path for a user-run OpenCode session: prefrontal-core enrolls it
    /// through the management surface, the plugin admits it over HTTP with the endpoint
    /// file's secret, and its Magic Context calls open one route under the enrolled scope.
    #[tokio::test]
    #[ignore = "requires THALAMUS_SUBCONSCIOUS_ROOT at the pinned daemon; supervised harness and fake MC"]
    async fn real_daemon_user_bridge_enrolls_admits_and_relays_under_the_enrolled_scope() {
        use std::os::unix::{fs::PermissionsExt, process::CommandExt};
        let rig = scratch::scratch("user-bridge-daemon");
        let fixture = ckdev_binary(env!("CARGO_BIN_EXE_harness-native-fixture"));
        let harness = ckdev_binary(env!("CARGO_BIN_EXE_ck-thalamus-harness"));
        let source = pinned_daemon::build_ck_subc();
        let daemon = ckdev_binary(&source);
        for name in [
            "config/cortexkit",
            "runtime",
            "data",
            "home",
            "cache",
            "state",
            "project",
            "mc",
        ] {
            scratch::create_private_dir_all(&rig.join(name)).unwrap();
        }
        let runtime = rig.join("runtime");
        let scopes = rig.join("scopes.json");
        let binds = rig.join("mc-binds.jsonl");
        let project = rig.join("project");
        let executable = rig.join("opencode");
        std::fs::write(
            &executable,
            include_str!("../../thalamus-harness-opencode/src/host/fake_opencode.py"),
        )
        .unwrap();
        std::fs::set_permissions(&executable, std::fs::Permissions::from_mode(0o700)).unwrap();
        std::fs::write(rig.join("options.json"), json!({"bridge":true}).to_string()).unwrap();
        let host_runner = rig.join("mc/host-runner.js");
        std::fs::write(&host_runner, "").unwrap();
        let plugin = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../opencode-plugin/thalamus/index.mjs");
        let config = rig.join("harness.json");
        std::fs::write(&config, json!({"allowed_roots":[rig],"executable":executable,"plugin":plugin,
            "magic_context":{"enabled":true,"host_runner":host_runner,"project_root":rig,
                "connection_file":runtime.join("subc-connection.json"),"storage_dir":rig.join("mc/store"),
                "config_path":rig.join("mc/magic-context.jsonc")},
            "mc_relay":{"enabled":true,"connection_file":runtime.join("subc-connection.json")},
            "user_bridge":{"enabled":true}}).to_string()).unwrap();
        std::fs::write(rig.join("config/cortexkit/subc.jsonc"), json!({"version":1,"scope_authority_owners":["prefrontal-core"],"storage":{"backend":"sqlite","data_home":rig.join("data")},"modules":{
            "prefrontal-core":{"program":fixture,"reserved":true,"args":[],"env":{"FIXTURE_EVIDENCE":scopes}},
            "magic-context":{"program":fixture,"reserved":true,"args":[],"env":{"FIXTURE_EVIDENCE":binds}},
            MODULE_ID:{"program":harness,"reserved":true,"args":[],"env":{"THALAMUS_HARNESS_CONFIG":config}}
        }}).to_string()).unwrap();
        let mut command = Command::new(daemon);
        command
            .process_group(0)
            .current_dir(&rig)
            .env("HOME", rig.join("home"))
            .env("XDG_CONFIG_HOME", rig.join("config"))
            .env("XDG_RUNTIME_DIR", &runtime)
            .env("XDG_DATA_HOME", rig.join("data"))
            .env("XDG_CACHE_HOME", rig.join("cache"))
            .env("XDG_STATE_HOME", rig.join("state"))
            .env("SUBC_PORT", "0")
            .stdout(std::fs::File::create(rig.join("daemon.log")).unwrap())
            .stderr(Stdio::inherit());
        set_test_child_umask(&mut command);
        let child = command.spawn().unwrap();
        let group = child.id();
        let _daemon = Daemon { child, group };
        let connection_path = runtime.join("subc-connection.json");
        wait_for_file(&connection_path).await;
        wait_for_file(&scopes).await;
        let files = rig.join("data/cortexkit/thalamus-harness/user-bridge");
        wait_for_file(&files.join("endpoint.json")).await;
        assert_eq!(
            std::fs::metadata(&files).unwrap().permissions().mode() & 0o777,
            0o700
        );
        let endpoint: Value =
            serde_json::from_slice(&std::fs::read(files.join("endpoint.json")).unwrap()).unwrap();
        assert_eq!(endpoint["version"], 1);
        assert_eq!(endpoint["secret"].as_str().unwrap().len(), 64);
        let address = endpoint["url"]
            .as_str()
            .unwrap()
            .strip_prefix("http://")
            .unwrap()
            .to_owned();
        let secret = endpoint["secret"].as_str().unwrap().to_owned();
        let connection = connection_file::read(&connection_path).unwrap();
        let endpoint = &connection.endpoints[0];
        let mut stream = TcpStream::connect((endpoint.host.as_str(), endpoint.port))
            .await
            .unwrap();
        authenticate_client(&mut stream, &connection, Duration::from_secs(2))
            .await
            .unwrap();
        let scope_owner: Value = serde_json::from_slice(&std::fs::read(&scopes).unwrap()).unwrap();
        let deadline = Instant::now() + Duration::from_secs(60);
        let mut corr = 10;
        loop {
            let catalog = rpc(&mut stream, 0, 0, corr, json!({"op":"catalog.list"})).await;
            corr += 1;
            if ["magic-context", MODULE_ID].iter().all(|id| {
                catalog["modules"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|m| m["module_id"] == *id)
            }) {
                break;
            }
            assert!(Instant::now() < deadline, "modules did not register");
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        // The route carries prefrontal-core's consumer identity, so the daemon stamps
        // reserved:prefrontal-core as its principal.
        let route = route_open(&mut stream, &mut corr, json!({"op":"route.open","target":RouteTarget::ManagementSurface {module_id:MODULE_ID.into()},"identity":BindIdentity::new(rig.clone(), "harness-e2e", "user-bridge"),"consumer_identity":scope_owner["consumer_identity"]}), deadline).await.unwrap();
        corr += 1;
        let channel = route["route_channel"].as_u64().unwrap() as u16;
        let epoch = route["route_epoch"].as_u64().unwrap() as u32;
        let enrolled = rpc(&mut stream, channel, epoch, corr, json!({"method":"harness.user_session.enroll","params":{"harness":"opencode","session":"ses_user","project_root":project,"scope":{"owner":"reserved:prefrontal-core","ref":"carrier","epoch":1}}})).await;
        corr += 1;
        assert_eq!(enrolled["result"]["ok"], true, "{enrolled}");
        let mirrored: Value =
            serde_json::from_slice(&std::fs::read(files.join("enrolled.json")).unwrap()).unwrap();
        assert_eq!(
            mirrored["sessions"]["ses_user"]["project_root"],
            json!(project)
        );
        let json_headers = [("content-type", "application/json".to_owned())];
        let admit = |session: &str| {
            json!({"session":session,"project_root":project,"opencode_version":"1.18.35"})
                .to_string()
                .into_bytes()
        };
        let (status, _, body) = post(
            &address,
            "/bridge/v2/user/admit",
            &secret,
            &json_headers,
            admit("ses_other"),
        )
        .await;
        assert_eq!(status, hyper::StatusCode::OK);
        assert_eq!(
            serde_json::from_slice::<Value>(&body).unwrap(),
            json!({"decision":"not_enrolled"})
        );
        let (status, _, body) = post(
            &address,
            "/bridge/v2/user/admit",
            &secret,
            &json_headers,
            admit("ses_user"),
        )
        .await;
        assert_eq!(status, hyper::StatusCode::OK);
        let admitted: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(admitted["decision"], "bridged", "{admitted}");
        assert_eq!(admitted["binding"]["harness"], "opencode");
        assert_eq!(admitted["binding"]["session"], "ses_user");
        assert_eq!(admitted["binding"]["project_root"], json!(project));
        let token = admitted["session_token"].as_str().unwrap().to_owned();
        assert!(!binds.exists(), "admission opened an MC route eagerly");
        let bytes = b"{ \"method\":\"transform.hook\", \"params\":{}}\r\n";
        let relay_headers = |id: &str| {
            vec![
                ("content-type", "application/octet-stream".to_owned()),
                ("x-thalamus-project-root", project.display().to_string()),
                ("x-thalamus-session", "ses_user".to_owned()),
                ("x-thalamus-request-id", id.to_owned()),
                (
                    "x-thalamus-deadline-ms",
                    (std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .unwrap()
                        .as_millis()
                        + 5000)
                        .to_string(),
                ),
            ]
        };
        let (status, headers, body) = post(
            &address,
            "/bridge/v2/mc/request",
            &token,
            &relay_headers("00000000-0000-4000-8000-000000000001"),
            bytes.to_vec(),
        )
        .await;
        assert_eq!(
            status,
            hyper::StatusCode::OK,
            "{}",
            String::from_utf8_lossy(&body)
        );
        assert_eq!(headers["x-thalamus-mc-source"], "answer");
        assert_eq!(body, bytes);
        let bindings: Vec<Value> = std::fs::read_to_string(&binds)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(bindings.len(), 1);
        assert_eq!(bindings[0]["scope"]["ref"], "carrier");
        assert_eq!(bindings[0]["scope"]["scope_epoch"], 1);
        assert_eq!(
            bindings[0]["scope"]["owner"],
            json!({"kind":"reserved","module_id":"prefrontal-core"})
        );
        let unenrolled = rpc(
            &mut stream,
            channel,
            epoch,
            corr,
            json!({"method":"harness.user_session.unenroll","params":{"session":"ses_user"}}),
        )
        .await;
        assert_eq!(unenrolled["result"], json!({"ok":true,"removed":true}));
        let (status, _, _) = post(
            &address,
            "/bridge/v2/mc/request",
            &token,
            &relay_headers("00000000-0000-4000-8000-000000000002"),
            bytes.to_vec(),
        )
        .await;
        assert_eq!(
            status,
            hyper::StatusCode::UNAUTHORIZED,
            "an unenrolled token still relayed"
        );
    }
}

struct Daemon {
    child: std::process::Child,
    group: u32,
}
impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = Command::new("/bin/kill")
            .args(["-KILL", "--", &format!("-{}", self.group)])
            .status();
        let _ = self.child.wait();
    }
}
async fn rpc_frame(
    stream: &mut TcpStream,
    channel: u16,
    epoch: u32,
    corr: u64,
    body: Value,
) -> (FrameType, Vec<u8>) {
    write_frame(
        stream,
        &Frame::build(
            FrameType::Request,
            Flags::new(false, Priority::Interactive, false),
            channel,
            epoch,
            corr,
            serde_json::to_vec(&body).unwrap(),
        )
        .unwrap(),
    )
    .await
    .unwrap();
    timeout(Duration::from_secs(30), async {
        loop {
            let frame = read_frame(stream)
                .await
                .unwrap()
                .expect("daemon connection closed");
            if frame.header.corr == corr
                && matches!(frame.header.ty, FrameType::Response | FrameType::Error)
            {
                return (frame.header.ty, frame.body);
            }
        }
    })
    .await
    .expect("correlated daemon reply")
}
async fn rpc(stream: &mut TcpStream, channel: u16, epoch: u32, corr: u64, body: Value) -> Value {
    let (frame_type, body) = rpc_frame(stream, channel, epoch, corr, body).await;
    assert_eq!(
        frame_type,
        FrameType::Response,
        "{}",
        String::from_utf8_lossy(&body)
    );
    serde_json::from_slice(&body).unwrap()
}

async fn route_open(
    stream: &mut TcpStream,
    corr: &mut u64,
    request: Value,
    deadline: Instant,
) -> Result<Value, String> {
    let mut last_reply = "<no reply yet>".to_owned();
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        let (frame_type, body) =
            match timeout(remaining, rpc_frame(stream, 0, 0, *corr, request.clone())).await {
                Ok(reply) => reply,
                Err(_) => {
                    return Err(format!(
                        "route.open did not become available before its 60 s deadline; \
                     last reply: {last_reply}"
                    ));
                }
            };
        last_reply = format!("{frame_type:?} {}", String::from_utf8_lossy(&body));
        match frame_type {
            FrameType::Response => {
                return serde_json::from_slice(&body).map_err(|error| {
                    format!("invalid route.open response ({error}); {last_reply}")
                });
            }
            FrameType::Error => {
                let error: Value = serde_json::from_slice(&body).map_err(|error| {
                    format!("invalid route.open Error body ({error}); {last_reply}")
                })?;
                if error["code"] != "target_unavailable" {
                    return Err(format!("route.open failed; last reply: {last_reply}"));
                }
            }
            ty => {
                return Err(format!(
                    "unexpected route.open frame {ty:?}; last reply: {last_reply}"
                ))
            }
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "route.open target remained unavailable through its 60 s deadline; \
                 last reply: {last_reply}"
            ));
        }
        *corr = corr.checked_add(1).ok_or_else(|| {
            format!("route.open correlation id overflow; last reply: {last_reply}")
        })?;
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}
async fn wait_for_file(path: &std::path::Path) {
    let deadline = Instant::now() + Duration::from_secs(60);
    while !path.exists() {
        assert!(Instant::now() < deadline, "missing {}", path.display());
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

#[tokio::test]
#[ignore = "requires THALAMUS_SUBCONSCIOUS_ROOT at the pinned test daemon revision"]
async fn real_daemon_handshake_health_describe_and_clean_eof() {
    use std::os::unix::fs::PermissionsExt;
    use std::os::unix::process::CommandExt;
    let rig = scratch::scratch("real-daemon");
    let binary = ckdev_binary(env!("CARGO_BIN_EXE_ck-thalamus-harness"));
    assert_eq!(binary.file_name().unwrap(), "ckdev-thalamus-harness");
    let source = pinned_daemon::build_ck_subc();
    let daemon_binary = ckdev_binary(&source);
    let wrapper = rig.join("witness.sh");
    let exit_file = rig.join("module.exit");
    let executable = rig.join("opencode");
    std::fs::write(
        &executable,
        include_str!("../../thalamus-harness-opencode/src/host/fake_opencode.py").replace(
            r#"result = {"id": "ses_fake"}"#,
            r#"result = {"id": "ses_fake", "directory": self.headers.get("x-opencode-directory")}"#,
        ),
    )
    .unwrap();
    std::fs::set_permissions(&executable, std::fs::Permissions::from_mode(0o700)).unwrap();
    std::fs::write(rig.join("options.json"), json!({"bridge":true}).to_string()).unwrap();
    let plugin = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../opencode-plugin/thalamus/index.mjs")
        .canonicalize()
        .unwrap();
    let harness_config = rig.join("harness.json");
    std::fs::write(
        &harness_config,
        serde_json::to_vec(&json!({"allowed_roots":[rig],"executable":executable,"plugin":plugin}))
            .unwrap(),
    )
    .unwrap();
    // The shell records wait's exit status for the module, independently of the
    // daemon. Kill only the daemon PID: killing the group would also kill the
    // module and could not prove that observing socket EOF makes it exit itself.
    std::fs::write(
        &wrapper,
        format!(
            "#!/bin/sh\n\"{}\" \"$@\" &\nchild=$!\nwait \"$child\"\necho \"$?\" > \"{}\"\n",
            binary.display(),
            exit_file.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o755)).unwrap();
    let config = rig.join("config/cortexkit");
    let runtime = rig.join("runtime");
    let data = rig.join("data");
    for dir in [&config, &runtime, &data] {
        scratch::create_private_dir_all(dir).unwrap();
    }
    std::fs::write(
        config.join("subc.jsonc"),
        serde_json::to_vec_pretty(&json!({
            "version":1,"storage":{"backend":"sqlite","data_home":data},
            "modules":{MODULE_ID:{"program":wrapper,"reserved":true,"args":[],"env":{"THALAMUS_HARNESS_CONFIG":harness_config}}}
        }))
        .unwrap(),
    )
    .unwrap();
    let mut command = Command::new(daemon_binary);
    command
        .process_group(0)
        .env("XDG_CONFIG_HOME", rig.join("config"))
        .env("XDG_RUNTIME_DIR", &runtime)
        .env("XDG_DATA_HOME", &data)
        .env("SUBC_PORT", "0")
        .stdout(std::fs::File::create(rig.join("daemon.log")).unwrap())
        .stderr(Stdio::inherit());
    // The daemon and the module it supervises create directories after startup, so their
    // inherited umask must not make those paths group-writable on shared CI runners.
    set_test_child_umask(&mut command);
    let child = command.spawn().unwrap();
    let group = child.id();
    let mut daemon = Daemon { child, group };
    let connection_file = runtime.join("subc-connection.json");
    wait_for_file(&connection_file).await;
    let connection = connection_file::read(&connection_file).unwrap();
    let endpoint = &connection.endpoints[0];
    let mut consumer = timeout(
        Duration::from_secs(10),
        TcpStream::connect((endpoint.host.as_str(), endpoint.port)),
    )
    .await
    .unwrap()
    .unwrap();
    authenticate_client(&mut consumer, &connection, Duration::from_secs(2))
        .await
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut corr = 10;
    loop {
        let catalog = rpc(&mut consumer, 0, 0, corr, json!({"op":"catalog.list"})).await;
        corr += 1;
        if catalog["modules"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["module_id"] == MODULE_ID)
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "module did not complete HELLO handshake: {catalog}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let identity = BindIdentity::new(PathBuf::from(&rig), "harness-e2e", "test-session");
    let target = RouteTarget::ManagementSurface {
        module_id: MODULE_ID.into(),
    };
    let route = route_open(
        &mut consumer,
        &mut corr,
        json!({"op":"route.open","target":target,"identity":identity}),
        deadline,
    )
    .await
    .unwrap_or_else(|error| panic!("{error}"));
    corr += 1;
    let result = rpc(
        &mut consumer,
        route["route_channel"].as_u64().unwrap() as u16,
        route["route_epoch"].as_u64().unwrap() as u32,
        corr,
        json!({"method":"harness.describe"}),
    )
    .await;
    assert_eq!(result["result"]["module_id"], MODULE_ID);
    assert_eq!(result["result"]["adapters"][0]["harness"], "opencode");
    assert_eq!(
        result["result"]["admitted_adapters"], 0,
        "idle module unexpectedly opened a session"
    );
    assert_eq!(result["result"]["health"]["status"], "ok", "{result}");
    for name in [
        "store",
        "lease",
        "migration",
        "control",
        "host_readiness",
        "bridge_handshake",
        "observation_quality",
    ] {
        assert_eq!(
            result["result"]["health"]["metrics"]["components"][name]["ready"], true,
            "{name}: {result}"
        );
    }
    daemon.child.kill().unwrap();
    daemon.child.wait().unwrap();
    wait_for_file(&exit_file).await;
    assert_eq!(
        std::fs::read_to_string(exit_file).unwrap().trim(),
        "0",
        "daemon EOF must produce process exit 0"
    );
}

#[tokio::test]
#[ignore = "requires THALAMUS_SUBCONSCIOUS_ROOT; private daemon scope owner, fake AFT, and supervised harness"]
async fn real_daemon_native_routes_require_listed_scope_carrier() {
    use std::os::unix::{fs::PermissionsExt, process::CommandExt};
    let rig = scratch::scratch("native-scope-carrier");
    let fixture = ckdev_binary(env!("CARGO_BIN_EXE_harness-native-fixture"));
    // The daemon launches this disclaimed; a path under target/ would be a fresh binary
    // read from wherever the build lives, so require the published copy.
    assert_ne!(
        fixture,
        PathBuf::from(env!("CARGO_BIN_EXE_harness-native-fixture")),
        "the native fixture must be launched from its published ckdev copy, not target/"
    );
    let real_aft = std::env::var_os("THALAMUS_PRIVATE_AFT_BIN")
        .map(PathBuf::from)
        .map(|source| {
            let published = ckdev_binary(&source);
            assert_ne!(
                published, source,
                "private AFT must be published before supervision"
            );
            published
        });
    let aft_program = real_aft.clone().unwrap_or_else(|| fixture.clone());
    let binary = ckdev_binary(env!("CARGO_BIN_EXE_ck-thalamus-harness"));
    let source = pinned_daemon::build_ck_subc();
    let daemon_binary = ckdev_binary(&source);
    let config = rig.join("config/cortexkit");
    let runtime = rig.join("runtime");
    let data = rig.join("data");
    for path in [&config, &runtime, &data] {
        scratch::create_private_dir_all(path).unwrap();
    }
    let executable = rig.join("opencode");
    std::fs::write(
        &executable,
        include_str!("../../thalamus-harness-opencode/src/host/fake_opencode.py").replace(
            r#"result = {"id": "ses_fake"}"#,
            r#"result = {"id": "ses_fake", "directory": self.headers.get("x-opencode-directory")}"#,
        ),
    )
    .unwrap();
    std::fs::set_permissions(&executable, std::fs::Permissions::from_mode(0o700)).unwrap();
    let launch_evidence = rig.join("launch.json");
    std::fs::write(
        rig.join("options.json"),
        json!({"bridge":true,"launch_evidence":launch_evidence}).to_string(),
    )
    .unwrap();
    let plugin =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../opencode-plugin/thalamus/index.mjs");
    let harness_config = rig.join("harness.json");
    std::fs::write(&harness_config, json!({"allowed_roots":[rig],"executable":executable,"plugin":plugin,"native_tools":{"enabled":true,"connection_file":runtime.join("subc-connection.json"),"project_root":rig}}).to_string()).unwrap();
    let scope_evidence = rig.join("scopes.json");
    let bind_evidence = rig.join("binds.jsonl");
    for name in ["home", "cache", "state"] {
        scratch::create_private_dir_all(&rig.join(name)).unwrap();
    }
    std::fs::write(config.join("subc.jsonc"), json!({"version":1,"scope_authority_owners":["prefrontal-core"],"storage":{"backend":"sqlite","data_home":data},"modules":{
        "prefrontal-core":{"program":fixture,"reserved":true,"args":[],"env":{"FIXTURE_EVIDENCE":scope_evidence}},
        "aft":{"program":aft_program,"reserved":true,"args":[],"env":{"FIXTURE_EVIDENCE":bind_evidence}},
        MODULE_ID:{"program":binary,"reserved":true,"args":[],"env":{"THALAMUS_HARNESS_CONFIG":harness_config}}
    }}).to_string()).unwrap();
    let mut command = Command::new(daemon_binary);
    command
        .process_group(0)
        .env("HOME", rig.join("home"))
        .current_dir(&rig)
        .env("XDG_CACHE_HOME", rig.join("cache"))
        .env("XDG_STATE_HOME", rig.join("state"))
        .env("XDG_CONFIG_HOME", rig.join("config"))
        .env("XDG_RUNTIME_DIR", &runtime)
        .env("XDG_DATA_HOME", &data)
        .env("SUBC_PORT", "0")
        .stdout(std::fs::File::create(rig.join("daemon.log")).unwrap())
        .stderr(Stdio::inherit());
    // The daemon and its supervised fixture processes inherit this safe, test-only umask.
    set_test_child_umask(&mut command);
    let child = command.spawn().unwrap();
    let group = child.id();
    let _daemon = Daemon { child, group };
    let connection_path = runtime.join("subc-connection.json");
    wait_for_file(&connection_path).await;
    wait_for_file(&scope_evidence).await;
    let connection = connection_file::read(&connection_path).unwrap();
    let endpoint = &connection.endpoints[0];
    let mut stream = TcpStream::connect((endpoint.host.as_str(), endpoint.port))
        .await
        .unwrap();
    authenticate_client(&mut stream, &connection, Duration::from_secs(2))
        .await
        .unwrap();
    let mut corr = 10;
    let deadline = Instant::now() + Duration::from_secs(60);
    let catalog = timeout(Duration::from_secs(60), async {
        loop {
            let catalog = rpc(&mut stream, 0, 0, corr, json!({"op":"catalog.list"})).await;
            corr += 1;
            if ["aft", MODULE_ID].iter().all(|id| {
                catalog["modules"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|module| module["module_id"] == *id)
            }) {
                break catalog;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("private modules did not register");
    let mut tool_providers: Vec<_> = catalog["modules"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|module| {
            module["roles"]
                .as_array()
                .unwrap()
                .iter()
                .any(|role| role["role"] == "tool_provider")
        })
        .map(|module| module["module_id"].as_str().unwrap())
        .collect();
    tool_providers.sort_unstable();
    assert_eq!(tool_providers, ["aft"]);
    println!("native discovery daemon catalog tool providers: {tool_providers:?}");
    let scope_owner: Value =
        serde_json::from_slice(&std::fs::read(&scope_evidence).unwrap()).unwrap();
    let direct = route_open(&mut stream, &mut corr, json!({"op":"route.open","target":RouteTarget::ManagementSurface { module_id: MODULE_ID.into() },"identity":BindIdentity::new(rig.clone(), "harness-e2e", "direct-test")}), deadline)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    corr += 1;
    let borrowed = rpc(&mut stream, direct["route_channel"].as_u64().unwrap() as u16, direct["route_epoch"].as_u64().unwrap() as u32, corr, json!({"method":"harness.open","params":{"harness":"opencode","project_root":rig,"scope":{"owner":"reserved:prefrontal-core","ref":"carrier","epoch":1}}})).await;
    corr += 1;
    assert_eq!(
        borrowed["result"]["error"], "scope_owner_mismatch",
        "direct caller borrowed core's scope"
    );
    assert!(!bind_evidence.exists());
    let route = route_open(&mut stream, &mut corr, json!({"op":"route.open","target":RouteTarget::ManagementSurface { module_id: MODULE_ID.into() },"identity":BindIdentity::new(rig.clone(), "harness-e2e", "scope-test"),"consumer_identity":scope_owner["consumer_identity"]}), deadline)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    corr += 1;
    let channel = route["route_channel"].as_u64().unwrap() as u16;
    let epoch = route["route_epoch"].as_u64().unwrap() as u32;
    let denied = rpc(&mut stream, channel, epoch, corr, json!({"method":"harness.open","params":{"harness":"opencode","project_root":rig,"native_tools":[{"capabilities":["code.read/v1"],"allow":["read"]}],"scope":{"owner":"reserved:prefrontal-core","ref":"not-carrier","epoch":1}}})).await;
    corr += 1;
    assert_eq!(
        denied["result"]["error"], "capability_unserved",
        "unlisted module admitted scoped provider route: {denied}"
    );
    assert_eq!(denied["result"]["unreachable"], json!(["aft"]));
    assert!(!bind_evidence.exists(), "scope refusal reached the owner");
    let allowed = rpc(&mut stream, channel, epoch, corr, json!({"method":"harness.open","params":{"harness":"opencode","project_root":rig,"native_tools":[{"capabilities":["code.read/v1"],"allow":["read"]}],"scope":{"owner":"reserved:prefrontal-core","ref":"carrier","epoch":1}}})).await;
    corr += 1;
    assert_eq!(
        allowed["result"]["ok"], true,
        "listed carrier failed to open: {allowed}"
    );
    if real_aft.is_none() {
        let binds: Vec<Value> = std::fs::read_to_string(&bind_evidence)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        // Discovery and selection reuse the same provider/preset/params catalog.
        assert_eq!(
            binds.len(),
            1,
            "discovery and selection opened more than one catalog route"
        );
        assert_eq!(
            binds[0]["principal"],
            json!({"kind":"reserved","module_id":"thalamus-harness"})
        );
        assert_eq!(
            binds[0]["scope"]["owner"],
            json!({"kind":"reserved","module_id":"prefrontal-core"})
        );
        assert_eq!(binds[0]["scope"]["ref"], "carrier");
        assert_eq!(binds[0]["scope"]["scope_epoch"], 1);
    }
    let file = rig.join("fixture.txt");
    std::fs::write(&file, "SCOPED_OWNER_EXECUTED\n").unwrap();
    let launch: Value = serde_json::from_slice(&std::fs::read(&launch_evidence).unwrap()).unwrap();
    let url = launch["THALAMUS_BRIDGE_URL"].as_str().unwrap();
    let address = url.strip_prefix("http://").unwrap();
    let socket = TcpStream::connect(address).await.unwrap();
    let (mut sender, connection) =
        hyper::client::conn::http1::handshake(hyper_util::rt::TokioIo::new(socket))
            .await
            .unwrap();
    let task = tokio::spawn(async move {
        let _ = connection.await;
    });
    let native_id = allowed["result"]["session"]["native_id"].as_str().unwrap();
    let call = json!({"protocol_version":2,"request_id":"00000000-0000-0000-0000-000000000001","session_id":native_id,"tool":"read","call_id":"call_scoped","args":{"filePath":file}});
    let reply = sender
        .send_request(
            hyper::Request::builder()
                .method("POST")
                .uri("/bridge/v2/native-tools/execute")
                .header("Host", address)
                .header("Content-Type", "application/json")
                .header(
                    "Authorization",
                    format!(
                        "Bearer {}",
                        launch["THALAMUS_BRIDGE_TOKEN"].as_str().unwrap()
                    ),
                )
                .body(http_body_util::Full::new(bytes::Bytes::from(
                    call.to_string(),
                )))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(reply.status(), 200);
    use http_body_util::BodyExt;
    let result: Value =
        serde_json::from_slice(&reply.into_body().collect().await.unwrap().to_bytes()).unwrap();
    task.abort();
    assert_eq!(
        result["result"]["outcome"], "completed",
        "scoped execution failed: {result}"
    );
    assert!(result["result"]["result"]
        .to_string()
        .contains("SCOPED_OWNER_EXECUTED"));
    if real_aft.is_some() {
        assert!(
            result["result"]["result"]
                .get("structuredContent")
                .is_some(),
            "real AFT did not grant the scoped module first-party output"
        );
    } else {
        let binds: Vec<Value> = std::fs::read_to_string(&bind_evidence)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(binds.len(), 2);
        assert_eq!(binds[1]["identity"]["session"], native_id);
        assert_eq!(
            binds[1]["principal"],
            json!({"kind":"reserved","module_id":"thalamus-harness"})
        );
        assert_eq!(binds[1]["scope"], binds[0]["scope"]);
    }
    let closed = rpc(
        &mut stream,
        channel,
        epoch,
        corr,
        json!({"method":"harness.close","params":{"session":allowed["result"]["session"]["id"]}}),
    )
    .await;
    assert_eq!(closed["result"]["ok"], true);
    println!("private pinned daemon: real_aft={}; scope-denied AFT discovery reported unserved before bind; listed reserved harness carrier admitted catalog and read execution", real_aft.is_some());
}

#[cfg(test)]
mod route_open_retry_tests {
    use super::*;

    async fn scripted_daemon(
        replies: Vec<(FrameType, Value)>,
    ) -> (TcpStream, tokio::task::JoinHandle<usize>) {
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let address = listener.local_addr().unwrap();
        let client = TcpStream::connect(address).await.unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut requests = 0;
            for (frame_type, body) in replies {
                let request = read_frame(&mut stream)
                    .await
                    .unwrap()
                    .expect("test client stays connected");
                requests += 1;
                let frame = Frame::build(
                    frame_type,
                    Flags::new(false, Priority::Interactive, false),
                    request.header.channel,
                    request.header.epoch,
                    request.header.corr,
                    serde_json::to_vec(&body).unwrap(),
                )
                .unwrap();
                write_frame(&mut stream, &frame).await.unwrap();
            }
            requests
        });
        (client, server)
    }

    #[tokio::test]
    async fn route_open_retries_target_unavailable_then_succeeds() {
        let (mut client, server) = scripted_daemon(vec![
            (
                FrameType::Error,
                json!({
                    "code": "target_unavailable",
                    "message": "module has no live forwarding connection",
                }),
            ),
            (
                FrameType::Response,
                json!({ "route_channel": 12, "route_epoch": 3 }),
            ),
        ])
        .await;
        let mut corr = 40;

        let route = route_open(
            &mut client,
            &mut corr,
            json!({"op":"route.open"}),
            Instant::now() + Duration::from_secs(30),
        )
        .await
        .unwrap();

        assert_eq!(route["route_channel"], 12);
        assert_eq!(route["route_epoch"], 3);
        assert_eq!(server.await.unwrap(), 2, "route.open was not retried once");
    }

    #[tokio::test]
    async fn route_open_does_not_retry_other_error_codes() {
        let (mut client, server) = scripted_daemon(vec![(
            FrameType::Error,
            json!({ "code": "unknown_method", "message": "not a route error" }),
        )])
        .await;
        let mut corr = 50;

        let error = route_open(
            &mut client,
            &mut corr,
            json!({"op":"route.open"}),
            Instant::now() + Duration::from_secs(30),
        )
        .await
        .unwrap_err();

        assert!(
            error.contains("unknown_method"),
            "last reply missing: {error}"
        );
        assert_eq!(
            server.await.unwrap(),
            1,
            "non-target errors must fail immediately"
        );
    }
}
