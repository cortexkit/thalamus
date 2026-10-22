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
async fn real_daemon_handshake_role_describe_and_clean_eof() {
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
        json!({"method":"role.describe","params":{}}),
    )
    .await;
    // The llm-runner surface answers on the module's own management route. Its reply
    // body is exactly `{"result": <answer>}`, which the contract's reader checks.
    let answer: Value =
        cortexkit_role_llm_runner::wire::read_reply(&serde_json::to_vec(&result).unwrap())
            .unwrap_or_else(|e| panic!("role.describe is not wrapped once: {e}: {result}"));
    assert_eq!(answer["extensions"], json!(["harness.delete"]), "{result}");
    daemon.child.kill().unwrap();
    daemon.child.wait().unwrap();
    wait_for_file(&exit_file).await;
    assert_eq!(
        std::fs::read_to_string(exit_file).unwrap().trim(),
        "0",
        "daemon EOF must produce process exit 0"
    );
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
