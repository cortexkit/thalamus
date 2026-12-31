#![cfg(any(unix, windows))]

#[cfg(unix)]
use std::os::unix::process::CommandExt;

use cortexkit_test_support::ckdev_binary;
use serde_json::{json, Value};
use std::{
    process::{Command, Stdio},
    time::Duration,
};
use subc_protocol::{BindIdentity, Flags, Frame, FrameType, Priority, RouteTarget};
use subc_transport::{authenticate_client, connection_file, read_frame, write_frame};
use thalamus_harness_module::MODULE_ID;
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::TcpStream,
    time::{timeout, Instant},
};
#[path = "support/pinned_daemon.rs"]
mod pinned_daemon;
#[path = "support/scratch.rs"]
mod scratch;

#[path = "support/process.rs"]
mod process;
use process::set_test_child_umask;

struct Daemon {
    child: std::process::Child,
}
impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}
async fn rpc_frame(
    stream: &mut (impl AsyncRead + AsyncWrite + Unpin),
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
async fn rpc(
    stream: &mut (impl AsyncRead + AsyncWrite + Unpin),
    channel: u16,
    epoch: u32,
    corr: u64,
    body: Value,
) -> Value {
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
                // The daemon answers `module_warming` while the module it supervises has
                // not registered yet (a start under load), and `target_unavailable` while
                // the module has no forwarding connection; both clear on their own.
                if !matches!(
                    error["code"].as_str(),
                    Some("target_unavailable" | "module_warming")
                ) {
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

async fn wait_json(path: &std::path::Path, ready: impl Fn(&Value) -> bool) -> Value {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        if let Some(value) = std::fs::read(path)
            .ok()
            .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        {
            if ready(&value) {
                return value;
            }
        }
        assert!(
            Instant::now() < deadline,
            "the fixture did not publish the expected metadata"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

#[tokio::test]
#[ignore = "requires THALAMUS_SUBCONSCIOUS_ROOT at the pinned test daemon revision"]
async fn real_daemon_handshake_role_describe_and_unrequested_registration_eof() {
    daemon_handshake(false, false).await;
}

#[cfg(unix)]
#[tokio::test]
#[ignore = "requires THALAMUS_SUBCONSCIOUS_ROOT at the pinned test daemon revision"]
async fn real_daemon_delivers_daemon_shutdown_to_the_opted_in_harness() {
    daemon_handshake(true, false).await;
}

#[cfg(unix)]
#[tokio::test]
#[ignore = "requires THALAMUS_SUBCONSCIOUS_ROOT at the pinned test daemon revision"]
async fn real_daemon_admits_and_ends_a_personal_pi_chat() {
    daemon_handshake(false, true).await;
}

async fn daemon_handshake(
    #[cfg_attr(not(unix), allow(unused_variables))] shutdown: bool,
    personal: bool,
) {
    let rig = scratch::scratch("real-daemon");
    let binary = ckdev_binary(env!("CARGO_BIN_EXE_ck-thalamus-harness"));
    let vault = ckdev_binary(env!("CARGO_BIN_EXE_harness-native-fixture"));
    assert_eq!(
        binary.file_name().unwrap().to_str().unwrap(),
        format!("ckdev-thalamus-harness{}", std::env::consts::EXE_SUFFIX),
    );
    let source = pinned_daemon::build_ck_subc();
    let daemon_binary = ckdev_binary(&source);
    // On Windows the daemon's kill-on-close Job Object ends the module when
    // the daemon dies, so the module's exit cannot prove it observed registration EOF.
    #[cfg(unix)]
    let (program, exit_file) = {
        let wrapper = rig.join("witness.sh");
        let exit_file = rig.join("module.exit");
        // The shell records the module's exit status independently of the daemon.
        thalamus_harness::test_support::write_executable(
            &wrapper,
            format!(
                "#!/bin/sh\n\"{}\" \"$@\" &\nchild=$!\nwait \"$child\"\necho \"$?\" > \"{}\"\n",
                binary.display(),
                exit_file.display()
            )
            .as_bytes(),
        )
        .unwrap();
        (wrapper, exit_file)
    };
    #[cfg(windows)]
    let program = binary;
    let config = rig.join("config/cortexkit");
    let runtime = rig.join("runtime");
    let data = rig.join("data");
    for dir in [&config, &runtime, &data] {
        scratch::create_private_dir_all(dir).unwrap();
    }
    let harness_config = rig.join("harness-config.json");
    let deployment = if personal {
        json!({"format":2,"personal_chats":{"enabled":true}})
    } else {
        json!({"format":2})
    };
    std::fs::write(&harness_config, deployment.to_string()).unwrap();
    let vault_ready = rig.join("vault-ready");
    let vault_metadata = rig.join("vault-metadata.json");
    std::fs::write(
        config.join("subc.jsonc"),
        serde_json::to_vec_pretty(&json!({
            "version":1,"storage":{"backend":"sqlite","data_home":data},
            "modules":{MODULE_ID:{"program":program,"reserved":true,"registration_channel":true,"args":[],
                    "env":{"THALAMUS_HARNESS_CONFIG":harness_config,"XDG_CONFIG_HOME":rig.join("config")}},
                "claustrum":{"program":vault,"reserved":true,"env":{"FIXTURE_EVIDENCE":vault_metadata,"FIXTURE_VAULT_READY":vault_ready}}}
        }))
        .unwrap(),
    )
    .unwrap();
    let mut command = Command::new(daemon_binary);
    #[cfg(unix)]
    command.process_group(0);
    command
        .env("XDG_CONFIG_HOME", rig.join("config"))
        .env("XDG_RUNTIME_DIR", &runtime)
        .env("XDG_DATA_HOME", &data)
        .env("SUBC_PORT", "0")
        .stdout(std::fs::File::create(rig.join("daemon.log")).unwrap())
        .stderr(Stdio::inherit());
    #[cfg(windows)]
    command
        .env("USERPROFILE", &rig)
        .env("APPDATA", rig.join("config"))
        .env("LOCALAPPDATA", &data);
    // The daemon and the module it supervises create directories after startup, so their
    // inherited umask must not make those paths group-writable on shared CI runners.
    set_test_child_umask(&mut command);
    let child = command.spawn().unwrap();
    let _daemon = Daemon { child };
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
        if let Some(entry) = catalog["modules"]
            .as_array()
            .unwrap()
            .iter()
            .find(|m| m["module_id"] == MODULE_ID && !m["display_name"].is_null())
        {
            // The daemon took the manifest's display name and lists the module under
            // it, as the CortexKit apps show it. It lists a module that is still
            // starting before its HELLO, without the name, so wait for the name.
            assert_eq!(entry["display_name"], "Third-Party Harnesses", "{entry}");
            break;
        }
        assert!(
            Instant::now() < deadline,
            "module did not complete HELLO handshake: {catalog}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // Older vaults send unknown_method without an error class: startup waits and
    // health names that wait. The real registration/consumer claim path is used throughout.
    loop {
        let health = rpc(
            &mut consumer,
            0,
            0,
            corr,
            json!({"op":"supervisor.health_probe","module_id":MODULE_ID}),
        )
        .await;
        corr += 1;
        if health["detail"]
            .as_str()
            .is_some_and(|detail| detail.contains("Waiting for the Credential Vault"))
        {
            assert!(health["status"]
                .as_str()
                .is_some_and(|status| status.eq_ignore_ascii_case("degraded")));
            break;
        }
        assert!(
            Instant::now() < deadline,
            "health never named the vault wait"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        !vault_metadata.exists(),
        "startup wrote a secret before the vault answered"
    );
    std::fs::write(&vault_ready, "ready").unwrap();
    wait_json(&vault_metadata, |metadata| metadata["items"] == json!([])).await;
    if personal {
        exercise_personal_route(&mut consumer, &mut corr, &rig, &data).await;
        return;
    }
    #[cfg(windows)]
    let instance = {
        let snapshot = rpc(
            &mut consumer,
            0,
            0,
            corr,
            json!({"op":"supervisor.spawn_snapshot"}),
        )
        .await;
        corr += 1;
        let pid = snapshot["live"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["module_id"] == MODULE_ID)
            .and_then(|row| row["pid"].as_u64())
            .and_then(|pid| u32::try_from(pid).ok())
            .expect("supervisor snapshot names the registered module");
        thalamus_harness::process_identity::read_identity(pid)
            .unwrap()
            .expect("registered module is alive before disable")
    };
    // No host is enabled, so neither boot should create a relay capability.
    rpc(
        &mut consumer,
        0,
        0,
        corr,
        json!({"op":"supervisor.set_enabled","module_id":MODULE_ID,"enabled":false}),
    )
    .await;
    corr += 1;
    #[cfg(unix)]
    {
        wait_for_file(&exit_file).await;
        std::fs::remove_file(&exit_file).unwrap();
    }
    #[cfg(windows)]
    timeout(Duration::from_secs(60), async {
        while thalamus_harness::process_identity::read_identity(instance.pid).unwrap()
            == Some(instance.clone())
        {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("disabling the module stops its original process");
    std::fs::remove_file(&vault_metadata).unwrap();
    rpc(
        &mut consumer,
        0,
        0,
        corr,
        json!({"op":"supervisor.set_enabled","module_id":MODULE_ID,"enabled":true}),
    )
    .await;
    corr += 1;
    wait_json(&vault_metadata, |metadata| {
        metadata["items"] == json!([]) && metadata["reads"] == json!([])
    })
    .await;
    let identity = BindIdentity::new("harness-e2e", "test-session");
    let target = RouteTarget::ManagementSurface {
        module_id: MODULE_ID.into(),
    };
    let route = route_open(
        &mut consumer,
        &mut corr,
        json!({"op":"route.open","target":target,"identity":identity}),
        Instant::now() + Duration::from_secs(60),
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
    assert_eq!(
        answer["extensions"],
        json!(["harness.host_start"]),
        "{result}"
    );
    let contract = cortexkit_role_llm_runner::describe::check_describe(&answer).unwrap();
    assert!(contract.declares("causes"), "{result}");
    // The real daemon's HELLO_ACK must satisfy the module's feature check.
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        corr += 1;
        let health = rpc(
            &mut consumer,
            0,
            0,
            corr,
            json!({"op":"supervisor.health_probe","module_id":MODULE_ID}),
        )
        .await;
        let features = &health["metrics"]["components"]["daemon_features"];
        assert_eq!(features["missing_ops"], json!([]), "{health}");
        assert_eq!(features["ready"], true, "{health}");
        if health["status"]
            .as_str()
            .is_some_and(|status| status.eq_ignore_ascii_case("ok"))
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "module never reported healthy: {health}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    #[cfg(unix)]
    {
        let mut daemon = _daemon;
        if shutdown {
            let intent = rpc(
                &mut consumer,
                0,
                0,
                corr + 1,
                json!({"op":"daemon.shutdown_intent", "intent":"restart"}),
            )
            .await;
            assert_eq!(intent["intent"], "restart", "{intent}");
            let status = Command::new("kill")
                .args(["-TERM", &daemon.child.id().to_string()])
                .status()
                .unwrap();
            assert!(status.success(), "signal the private daemon: {status}");
            wait_for_file(&exit_file).await;
            assert_eq!(std::fs::read_to_string(&exit_file).unwrap().trim(), "0");
            let logs: String =
                std::fs::read_dir(data.join("cortexkit").join(MODULE_ID).join("logs"))
                    .unwrap()
                    .map(|entry| std::fs::read_to_string(entry.unwrap().path()).unwrap_or_default())
                    .collect();
            let drained: Vec<_> = logs
                .lines()
                .filter(|line| line.contains("the daemon is draining this module"))
                .collect();
            assert!(
                drained.iter().any(|line| line.contains("DaemonShutdown")),
                "the opted-in module did not receive daemon_shutdown; notices: {drained:?}"
            );
            assert!(
                logs.contains("daemon acknowledged readiness"),
                "the daemon did not acknowledge drain_ready for the idle harness; notices: {drained:?}"
            );
            return;
        }
        // Kill only the daemon; killing its group would also kill the module.
        daemon.child.kill().unwrap();
        daemon.child.wait().unwrap();
        wait_for_file(&exit_file).await;
        assert_ne!(
            std::fs::read_to_string(exit_file).unwrap().trim(),
            "0",
            "unrequested registration EOF must exit nonzero so the daemon restarts the module"
        );
    }
}

async fn exercise_personal_route(
    consumer: &mut TcpStream,
    corr: &mut u64,
    rig: &std::path::Path,
    data: &std::path::Path,
) {
    let app = rig.join("pi");
    let sessions = app.join("sessions");
    scratch::create_private_dir_all(&sessions).unwrap();
    let target = RouteTarget::ManagementSurface {
        module_id: MODULE_ID.into(),
    };
    let open = json!({"op":"route.open","target":target,"identity":{"harness":"pi","session":"own-app-real-daemon", "project_root":app}});
    let route = route_open(
        consumer,
        corr,
        open,
        Instant::now() + Duration::from_secs(60),
    )
    .await
    .unwrap();
    let channel = route["route_channel"].as_u64().unwrap() as u16;
    let epoch = route["route_epoch"].as_u64().unwrap() as u32;
    *corr += 1;
    let attached = rpc(
        consumer,
        channel,
        epoch,
        *corr,
        json!({"method":"personal.attach","params":{
            "format":1,"app":{"harness":"pi","version":"1"}, "plugin":"1", "folder":app,
            "store":{"sessions":sessions,"config":app}
        }}),
    )
    .await;
    assert!(attached["result"]["profile_id"].is_string(), "{attached}");
    *corr += 1;
    let opened = rpc(
        consumer,
        channel,
        epoch,
        *corr,
        json!({"method":"personal.open","params":{"session_id":"test-chat"}}),
    )
    .await;
    assert!(opened["result"].is_object(), "{opened}");
    let personal = [data.join(MODULE_ID), data.join("cortexkit").join(MODULE_ID)]
        .into_iter()
        .map(|root| root.join("personal/personal.db"))
        .find(|path| path.is_file())
        .expect("the test daemon opened the isolated personal database");
    let db =
        rusqlite::Connection::open_with_flags(personal, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap();
    let scope: String = db
        .query_row("SELECT scope FROM personal_app_chat", [], |row| row.get(0))
        .unwrap();
    let scope: Value = serde_json::from_str(&scope).unwrap();
    let probe = json!({"op":"route.open","target":target,
        "identity":{"harness":"pi","session":scope["ref"]},
        "scope":{"owner":{"kind":"reserved","module_id":MODULE_ID},"ref":scope["ref"],"scope_epoch":scope["scope_epoch"]}});
    *corr += 1;
    let (kind, body) = rpc_frame(consumer, 0, 0, *corr, probe.clone()).await;
    assert_eq!(kind, FrameType::Error);
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap()["code"],
        "scope_not_carrier"
    );
    *corr += 1;
    rpc(
        consumer,
        channel,
        epoch,
        *corr,
        json!({"method":"personal.closed","params":{"session_id":"test-chat"}}),
    )
    .await;
    // The chat's background commands could still run, and no Agent Foundational Toolkit is here
    // to say that none does. The module gives it two minutes before it ends the scope.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(300);
    loop {
        *corr += 1;
        let (kind, body) = rpc_frame(consumer, 0, 0, *corr, probe.clone()).await;
        assert_eq!(kind, FrameType::Error);
        let code = serde_json::from_slice::<Value>(&body).unwrap()["code"].clone();
        if code == "scope_not_live" {
            break;
        }
        assert_eq!(code, "scope_not_carrier");
        assert!(
            tokio::time::Instant::now() < deadline,
            "the scope never ended"
        );
        tokio::time::sleep(Duration::from_secs(5)).await;
    }
    assert_eq!(
        db.query_row("SELECT COUNT(*) FROM personal_app_chat", [], |row| row
            .get::<_, i64>(0))
            .unwrap(),
        0
    );
}

#[path = "real_daemon_e2e/config_gate.rs"]
mod config_gate;

#[cfg(target_os = "linux")]
#[path = "real_daemon_e2e/operator_confirm.rs"]
mod operator_confirm;

#[path = "real_daemon_e2e/turn_event_fetch.rs"]
mod turn_event_fetch;

#[path = "real_daemon_e2e/damaged_store.rs"]
mod damaged_store;

#[cfg(unix)]
#[path = "real_daemon_e2e/tool_call_restart.rs"]
mod tool_call_restart;

#[cfg(unix)]
#[path = "real_daemon_e2e/later_epoch.rs"]
mod later_epoch;

// Windows has no in-place daemon upgrade. The existing Linux rig also uses
// Linux-specific supervision and executable swap checks.
#[cfg(target_os = "linux")]
#[path = "real_daemon_e2e/live_upgrade.rs"]
mod live_upgrade;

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
                    "code": "module_warming",
                    "message": "module_id 'thalamus-harness' is supervised but not available",
                    "detail": {"expected_back": true, "state": "running"},
                }),
            ),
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
        assert_eq!(server.await.unwrap(), 3, "route.open was not retried twice");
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
