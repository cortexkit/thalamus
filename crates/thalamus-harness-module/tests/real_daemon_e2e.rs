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
async fn rpc(stream: &mut TcpStream, channel: u16, epoch: u32, corr: u64, body: Value) -> Value {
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
                assert_eq!(
                    frame.header.ty,
                    FrameType::Response,
                    "{}",
                    String::from_utf8_lossy(&frame.body)
                );
                return serde_json::from_slice(&frame.body).unwrap();
            }
        }
    })
    .await
    .expect("correlated daemon reply")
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
    let daemon_binary = ckdev_binary(pinned_daemon::build_ck_subc());
    let wrapper = rig.join("witness.sh");
    let exit_file = rig.join("module.exit");
    let executable = rig.join("opencode");
    std::fs::write(
        &executable,
        include_str!("../../thalamus-harness-opencode/src/host/fake_opencode.py"),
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
        serde_json::to_vec(&json!({"executable":executable,"plugin":plugin})).unwrap(),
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
        std::fs::create_dir_all(dir).unwrap();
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
    let child = Command::new(daemon_binary)
        .process_group(0)
        .env("XDG_CONFIG_HOME", rig.join("config"))
        .env("XDG_RUNTIME_DIR", &runtime)
        .env("XDG_DATA_HOME", &data)
        .env("SUBC_PORT", "0")
        .stdout(std::fs::File::create(rig.join("daemon.log")).unwrap())
        .stderr(Stdio::inherit())
        .spawn()
        .unwrap();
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
    let route = rpc(
        &mut consumer,
        0,
        0,
        corr,
        json!({"op":"route.open","target":target,"identity":identity}),
    )
    .await;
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
