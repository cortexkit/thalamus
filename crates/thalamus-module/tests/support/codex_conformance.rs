//! The shipping gateway runs under the private daemon; the supervised harness
//! fixture supplies only an attested management bridge, never model responses.
use super::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

pub(super) async fn bridge(connection: PathBuf, rig: PathBuf) {
    use thalamus_harness_module::gateway_client::{GatewayClient, LiveGateway};
    let client = Arc::new(LiveGateway::from_environment(connection.clone(), rig.clone()).unwrap());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    assert_ne!(port, 9999);
    std::fs::write(
        rig.join("bridge-ready.json"),
        json!({"port":port}).to_string(),
    )
    .unwrap();
    loop {
        let (mut stream, _) = listener.accept().await.unwrap();
        let (client, connection, rig) = (client.clone(), connection.clone(), rig.clone());
        tokio::spawn(async move {
            let exchange = async {
                let mut header = Vec::new();
                while !header.ends_with(b"\r\n\r\n") {
                    assert!(header.len() < 8192);
                    header.push(stream.read_u8().await.unwrap());
                }
                let text = std::str::from_utf8(&header).unwrap();
                let length: usize = text
                    .lines()
                    .find_map(|line| {
                        let (key, value) = line.split_once(':')?;
                        key.eq_ignore_ascii_case("content-length")
                            .then(|| value.trim().parse().unwrap())
                    })
                    .unwrap();
                assert!(length < 65536);
                let mut bytes = vec![0; length];
                stream.read_exact(&mut bytes).await.unwrap();
                let request: Value = serde_json::from_slice(&bytes).unwrap();
                let result = if let Some(module) = request["module"].as_str() {
                    assert!(matches!(module, "claustrum" | "prefrontal-routing"));
                    assert!(request["method"].as_str().unwrap().starts_with("test."));
                    live_call(&connection, &rig, module, request.clone()).await
                } else {
                    match client
                        .call(
                            request["method"].as_str().unwrap(),
                            request["params"].clone(),
                        )
                        .await
                    {
                        Ok(value) => json!({"result":value}),
                        Err(_) => json!({"error":"management_refused"}),
                    }
                };
                let bytes = serde_json::to_vec(&result).unwrap();
                stream
                    .write_all(
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            bytes.len()
                        )
                        .as_bytes(),
                    )
                    .await
                    .unwrap();
                stream.write_all(&bytes).await.unwrap();
            };
            let _ = tokio::time::timeout(Duration::from_secs(40), exchange).await;
        });
    }
}

#[cfg(feature = "codex-conformance")]
struct Child(std::process::Child);
#[cfg(feature = "codex-conformance")]
impl Drop for Child {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[cfg(feature = "codex-conformance")]
async fn ready(path: &Path) -> Value {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(90);
    loop {
        if let Ok(bytes) = std::fs::read(path) {
            if let Ok(value) = serde_json::from_slice(&bytes) {
                return value;
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "readiness timed out: {}",
            path.display()
        );
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
}

#[cfg(feature = "codex-conformance")]
fn operator_config() -> Vec<(PathBuf, Option<Vec<u8>>)> {
    use sha2::{Digest, Sha256};
    let home = PathBuf::from(std::env::var_os("HOME").unwrap());
    let codex = std::env::var_os("CODEX_HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| home.join(".codex"));
    [codex.join("config.toml"), codex.join("auth.json")]
        .into_iter()
        .map(|p| {
            let digest = std::fs::read(&p)
                .ok()
                .map(|bytes| Sha256::digest(bytes).to_vec());
            (p, digest)
        })
        .collect()
}

pub(super) fn assert_unsafe_startup_refused(executable: PathBuf) {
    for (flag, upstream, reason) in [
        ("true", "http://127.0.0.1:1234", "invalid_aiproxy_codex"),
        (
            "1",
            "http://foreign.example:1234",
            "invalid_chatgpt_test_upstream",
        ),
        (
            "1",
            "http://192.0.2.1:1234",
            "invalid_chatgpt_test_upstream",
        ),
        (
            "0",
            "https://foreign.example",
            "invalid_chatgpt_test_upstream",
        ),
    ] {
        let output = std::process::Command::new(&executable)
            .args(["--subc", "/nonexistent-private-conformance-connection.json"])
            .env("AIPROXY_CODEX", flag)
            .env("AIPROXY_CHATGPT_UPSTREAM_HTTP", upstream)
            .env("AIPROXY_UPSTREAM_CREDENTIALS", "1")
            .output()
            .unwrap();
        assert!(
            !output.status.success(),
            "unsafe startup config was accepted"
        );
        assert!(
            String::from_utf8_lossy(&output.stderr).contains(reason),
            "startup must name {reason}"
        );
    }
}

#[cfg(feature = "codex-conformance")]
#[tokio::test]
#[ignore = "local-only: THALAMUS_CODEX_BIN=codex-cli 0.144.0, THALAMUS_CODEX_DRIVER_BIN and pinned THALAMUS_SUBCONSCIOUS_ROOT; fake accounts only"]
async fn real_codex_gateway_conformance() {
    let codex = std::env::var_os("THALAMUS_CODEX_BIN").expect("set THALAMUS_CODEX_BIN");
    let version = std::process::Command::new(&codex)
        .arg("--version")
        .output()
        .unwrap();
    assert!(version.status.success());
    assert_eq!(
        String::from_utf8(version.stdout).unwrap().trim(),
        "codex-cli 0.144.0",
        "refusing a different Codex version"
    );
    let before = operator_config();
    let wire = common::unique_temp_dir("codex-conformance-wire");
    common::create_private_dir_all(&wire).unwrap();
    let log = std::fs::File::create(wire.join("wire.log")).unwrap();
    let mut python = Child(
        std::process::Command::new("python3")
            .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../probes/codex/conformance.py"))
            .arg(&wire)
            .stdout(log.try_clone().unwrap())
            .stderr(log)
            .spawn()
            .unwrap(),
    );
    let ports = ready(&wire.join("wire-ready.json")).await;
    let (daemon, rig) =
        start_credential_daemon_with_codex(true, Some(ports["upstream"].as_u64().unwrap() as u16));
    let bridge = ready(&rig.join("bridge-ready.json")).await;
    let mut consumer = common::connect_consumer(&rig.join("runtime/subc-connection.json")).await;
    common::wait_for_catalog(&mut consumer, "thalamus", Duration::from_secs(60)).await;
    let route = common::route_open(&mut consumer, &rig, "codex-conformance", 77).await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    let mut corr = 78;
    let status = loop {
        let status = common::proxy_status(&mut consumer, route, corr).await;
        if !status["codex"]["status"].is_null() {
            break status;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "Codex route was not installed"
        );
        corr += 1;
        tokio::time::sleep(Duration::from_millis(30)).await;
    };
    let address: std::net::SocketAddr = status["bound_addr"].as_str().unwrap().parse().unwrap();
    assert_ne!(address.port(), 9999);
    assert_eq!(status["codex"]["enabled"], true);
    let driver = std::env::var_os("THALAMUS_CODEX_DRIVER_BIN")
        .expect("set THALAMUS_CODEX_DRIVER_BIN to the built harness libtest executable");
    let driver = ckdev_binary(PathBuf::from(driver));
    let log = std::fs::File::create(rig.join("driver.log")).unwrap();
    let mut child = Child(
        std::process::Command::new(driver)
            .args([
                "--ignored",
                "--exact",
                "gateway::conformance::real_codex_gateway_conformance_driver",
                "--nocapture",
            ])
            .env("THALAMUS_CODEX_BIN", codex)
            .env(
                "THALAMUS_CODEX_OBSERVER_PORT",
                ports["observer"].as_u64().unwrap().to_string(),
            )
            .env(
                "THALAMUS_CODEX_BRIDGE_PORT",
                bridge["port"].as_u64().unwrap().to_string(),
            )
            .env("THALAMUS_CODEX_GATEWAY_PORT", address.port().to_string())
            .env("THALAMUS_CODEX_EVIDENCE", &rig)
            .stdout(log.try_clone().unwrap())
            .stderr(log)
            .spawn()
            .unwrap(),
    );
    let deadline = tokio::time::Instant::now() + Duration::from_secs(600);
    let exit = loop {
        if let Some(exit) = child.0.try_wait().unwrap() {
            break exit;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "Codex driver timed out; {}",
            rig.display()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    let status = common::proxy_status(&mut consumer, route, corr + 1).await;
    std::fs::write(
        rig.join("proxy-status.json"),
        serde_json::to_vec(&status).unwrap(),
    )
    .unwrap();
    assert!(
        common::daemon_has_logged(&rig.join("data")),
        "secret scan needs active logs"
    );
    drop(daemon);
    let _ = python.0.kill();
    let _ = python.0.wait();
    scan_no_secret(&rig);
    scan_no_secret(&wire);
    assert_eq!(before, operator_config(), "operator Codex config changed");
    eprintln!(
        "Codex gateway evidence: {} and {}",
        rig.display(),
        wire.display()
    );
    assert!(
        exit.success(),
        "real Codex conformance driver failed; inspect driver.log"
    );
}
