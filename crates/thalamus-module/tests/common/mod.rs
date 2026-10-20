#![allow(dead_code)]
//! Shared consumer-side wire driver for the ck-thalamus e2e tests.
//!
//! Mirrors the ai-provider-quota template: authenticate as a client, `catalog.list`,
//! `route.open` the ManagementSurface, then drive `proxy.status` on the route
//! channel. Kept as a shared module so the real-daemon harness and any future
//! in-process harness use one consumer implementation.

use std::{
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};

use serde_json::Value;
use subc_protocol::{BindIdentity, Flags, Frame, FrameType, Priority, RouteTarget};
use subc_transport::{authenticate_client, connection_file, read_frame, write_frame};
use tokio::{
    net::TcpStream,
    time::{timeout, Instant},
};

pub const MODULE_ID: &str = "thalamus";

/// The test daemon and every module it launches inherit these homes. Set both
/// explicitly so an optional cache, log or credential path cannot fall back to the
/// operator's HOME.
pub fn isolate_child_homes(command: &mut std::process::Command, rig: &Path) {
    let home = rig.join("home");
    let data = rig.join("data");
    create_private_dir_all(&home).unwrap();
    create_private_dir_all(&data).unwrap();
    command.env("HOME", &home).env("XDG_DATA_HOME", &data);
}

#[cfg(test)]
mod private_home_tests {
    use super::*;

    #[test]
    fn child_home_and_data_destinations_stay_inside_the_rig() {
        let rig = tempfile::tempdir().unwrap();
        let scratch = std::env::temp_dir();
        let operator = PathBuf::from(std::env::var_os("HOME").expect("HOME"));
        let mut child = std::process::Command::new("not-launched");
        isolate_child_homes(&mut child, rig.path());
        for name in ["HOME", "XDG_DATA_HOME"] {
            let configured = child
                .get_envs()
                .find(|(key, _)| *key == name)
                .and_then(|(_, value)| value)
                .expect("private child home");
            let configured = Path::new(configured);
            assert!(configured.starts_with(rig.path()));
            assert!(
                configured.starts_with(&scratch),
                "child home outside scratch"
            );
            // A build runner may give the job a private HOME that holds its temp
            // directory; only there may scratch, and so the child, sit under HOME.
            assert!(
                !configured.starts_with(&operator) || scratch.starts_with(&operator),
                "child writes would escape into operator HOME"
            );
            std::fs::write(configured.join("private-marker"), "private").unwrap();
        }
    }
}
pub const SETUP_TIMEOUT: Duration = Duration::from_secs(10);
/// Upper bound on a freshly built daemon publishing its connection file.
///
/// Longer than the other setup budgets on purpose: the first execution of a newly
/// linked binary can stall for several seconds on systems that verify executables on
/// first launch, and that cost lands here rather than at build time.
pub const DAEMON_START_TIMEOUT: Duration = Duration::from_secs(60);
pub const READ_TIMEOUT: Duration = Duration::from_secs(10);
/// Upper bound on establishing a loopback connection in these tests.
pub const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Whether the daemon has written at least one line to its own log.
///
/// The daemon logs to a dated file under its data home,
/// `$XDG_DATA_HOME/cortexkit/run/logs/subc.<YYYY-MM-DD>.log`, and writes nothing to
/// stdout. A harness that points `XDG_DATA_HOME` inside its run directory therefore
/// keeps the daemon's evidence beside the test, and this is how it confirms that the
/// evidence is actually arriving rather than assuming it: a startup line is written
/// around the moment the connection file appears, so a daemon that is up and whose
/// file is still empty is one whose diagnostics are going somewhere else.
pub fn daemon_has_logged(data_home: &Path) -> bool {
    let Ok(entries) = std::fs::read_dir(data_home.join("cortexkit/run/logs")) else {
        return false;
    };
    entries.flatten().any(|entry| {
        let name = entry.file_name();
        let name = name.to_string_lossy();
        name.starts_with("subc.")
            && name.ends_with(".log")
            && entry.metadata().is_ok_and(|meta| meta.len() > 0)
    })
}

/// A process-unique scratch path, under the single directory this project owns in
/// the shared temp root rather than beside everything else in it.
pub fn unique_temp_dir(label: &str) -> PathBuf {
    let n = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    thalamus_core::test_scratch_dir(&format!("{label}-{n}"))
}

/// Create test-owned directories with owner-only access, independent of the runner's umask.
pub fn create_private_dir_all(path: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::{DirBuilderExt, PermissionsExt};

        let mut builder = std::fs::DirBuilder::new();
        builder.recursive(true).mode(0o700);
        builder.create(path)?;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))?;
    }
    #[cfg(not(unix))]
    std::fs::create_dir_all(path)?;
    Ok(())
}

/// Give a spawned daemon a safe inherited umask for directories it creates after startup.
/// Pre-creating every path is not sufficient because the daemon and its supervised module
/// create runtime and state directories as part of their normal startup.
#[cfg(unix)]
#[allow(unsafe_code)]
pub fn set_test_child_umask(command: &mut std::process::Command) {
    use std::os::unix::process::CommandExt;

    unsafe {
        command.pre_exec(|| {
            libc::umask(0o022);
            Ok(())
        });
    }
}

/// Connect to a daemon from its connection file and complete the client HMAC
/// handshake.
pub async fn connect_consumer(connection_file_path: &Path) -> TcpStream {
    let conn = connection_file::read(connection_file_path).unwrap();
    let endpoint = conn.endpoints.first().unwrap();
    // Bound the connect. A listener whose accept queue is full does not refuse the
    // connection on every platform: some silently drop the handshake and leave the
    // client retrying with exponential backoff, which presents as an indefinite hang
    // with no error to report. Bounding it turns that into a named failure instead of
    // a test that stops producing output.
    let mut stream = match timeout(
        CONNECT_TIMEOUT,
        TcpStream::connect((endpoint.host.as_str(), endpoint.port)),
    )
    .await
    {
        Ok(result) => result.unwrap(),
        Err(_) => panic!(
            "could not connect to the daemon at {}:{} within {CONNECT_TIMEOUT:?}",
            endpoint.host, endpoint.port
        ),
    };
    authenticate_client(&mut stream, &conn, Duration::from_secs(2))
        .await
        .unwrap();
    stream
}

/// Send a channel-0 control request and read until its channel-0 reply for `corr`.
/// Channel-0 frames carry the reserved epoch 0 (wire v2 §3.1).
pub async fn control_rpc(stream: &mut TcpStream, corr: u64, body: Value) -> Frame {
    let frame = Frame::build(
        FrameType::Request,
        Flags::new(false, Priority::Passive, false),
        0,
        0,
        corr,
        serde_json::to_vec(&body).unwrap(),
    )
    .unwrap();
    write_frame(stream, &frame).await.unwrap();
    read_until_channel0(stream, corr).await
}

/// Upper bound on how long a correlated reply may take to arrive.
///
/// The per-read timeout only bounds a single frame. The loops below discard frames
/// that do not match the correlation id they are waiting for, so without a bound
/// across the whole loop a steady arrival of unrelated frames waits forever while
/// every individual read succeeds well inside its own limit. This bounds the wait
/// itself, and is deliberately many times the per-read timeout so it can only trip
/// when the awaited reply is genuinely never coming.
const CORRELATED_REPLY_TIMEOUT: Duration = Duration::from_secs(60);

/// A frame seen while waiting, kept only to describe what arrived instead of the
/// reply if the wait has to give up.
fn describe(frame: &Frame) -> String {
    format!(
        "{{ch={} ty={:?} corr={}}}",
        frame.header.channel, frame.header.ty, frame.header.corr
    )
}

async fn read_until_channel0(stream: &mut TcpStream, corr: u64) -> Frame {
    let deadline = Instant::now() + CORRELATED_REPLY_TIMEOUT;
    let mut skipped: Vec<String> = Vec::new();
    loop {
        let frame = read_frame_timeout(stream).await;
        if frame.header.channel == 0
            && matches!(frame.header.ty, FrameType::Response | FrameType::Error)
            && frame.header.corr == corr
        {
            return frame;
        }
        skipped.push(describe(&frame));
        assert!(
            Instant::now() < deadline,
            "no control reply for corr={corr} within {CORRELATED_REPLY_TIMEOUT:?}; \
             saw {} other frame(s) meanwhile: [{}]",
            skipped.len(),
            skipped.join(", ")
        );
    }
}

pub async fn read_frame_timeout(stream: &mut TcpStream) -> Frame {
    timeout(READ_TIMEOUT, async {
        read_frame(stream)
            .await
            .unwrap()
            .expect("connection should stay open")
    })
    .await
    .expect("timed out waiting for a frame")
}

/// `catalog.list` → the `modules` array.
pub async fn catalog_list(stream: &mut TcpStream, corr: u64) -> Vec<Value> {
    let frame = control_rpc(stream, corr, serde_json::json!({ "op": "catalog.list" })).await;
    assert_eq!(frame.header.ty, FrameType::Response);
    let value: Value = serde_json::from_slice(&frame.body).unwrap();
    value["modules"].as_array().cloned().unwrap_or_default()
}

/// Poll `catalog.list` until the proxy module appears (real daemon spawns the
/// module asynchronously, so registration is not immediate after connect).
pub async fn wait_for_catalog(stream: &mut TcpStream, module_id: &str, wait: Duration) {
    let deadline = Instant::now() + wait;
    let mut corr = 1000;
    loop {
        let modules = catalog_list(stream, corr).await;
        if modules.iter().any(|m| m["module_id"] == module_id) {
            return;
        }
        if Instant::now() >= deadline {
            // Name what the catalog DID hold. A bare timeout cannot distinguish a daemon
            // that never spawned the module, a module that crashed on startup, and a host
            // too loaded to get there in time -- and those want different responses. The
            // observed list separates the first two from the third for free, because an
            // empty catalog and a catalog holding everything else are different failures.
            let seen: Vec<String> = modules
                .iter()
                .filter_map(|m| m["module_id"].as_str().map(str::to_owned))
                .collect();
            panic!(
                "module {module_id} did not appear in catalog within {wait:?}; \
                 catalog held {} module(s): {}",
                seen.len(),
                if seen.is_empty() {
                    "<none>".to_owned()
                } else {
                    seen.join(", ")
                }
            );
        }
        corr += 1;
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn json_route_open(project_root: &Path, session: &str) -> Value {
    let target = RouteTarget::ManagementSurface {
        module_id: MODULE_ID.to_string(),
    };
    let identity = BindIdentity::new(
        project_root.to_path_buf(),
        "thalamus-e2e".to_string(),
        session.to_string(),
    );
    serde_json::json!({
        "op": "route.open",
        "target": target,
        "identity": identity,
    })
}

/// A bound route as the client sees it: the daemon-assigned channel slot plus the
/// slot's binding epoch (wire v2 §3). Every frame on the route stamps both.
#[derive(Debug, Clone, Copy)]
pub struct Route {
    pub channel: u16,
    pub epoch: u32,
}

/// `route.open` the management surface; returns the bound route (channel + epoch).
pub async fn route_open(
    stream: &mut TcpStream,
    project_root: &Path,
    session: &str,
    corr: u64,
) -> Route {
    route_open_until(
        stream,
        project_root,
        session,
        corr,
        Instant::now() + CORRELATED_REPLY_TIMEOUT,
    )
    .await
    .unwrap_or_else(|error| panic!("{error}"))
}

async fn route_open_until(
    stream: &mut TcpStream,
    project_root: &Path,
    session: &str,
    mut corr: u64,
    deadline: Instant,
) -> Result<Route, String> {
    let request = json_route_open(project_root, session);
    let mut last_reply = "<no reply yet>".to_owned();
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        let frame = match timeout(remaining, control_rpc(stream, corr, request.clone())).await {
            Ok(frame) => frame,
            Err(_) => {
                return Err(format!(
                    "route.open did not become available before {CORRELATED_REPLY_TIMEOUT:?}; \
                     last reply: {last_reply}"
                ));
            }
        };
        last_reply = format!(
            "{:?} {}",
            frame.header.ty,
            String::from_utf8_lossy(&frame.body)
        );
        match frame.header.ty {
            FrameType::Response => {
                let value: Value = serde_json::from_slice(&frame.body).map_err(|error| {
                    format!("invalid route.open response ({error}); {last_reply}")
                })?;
                let channel = value["route_channel"].as_u64().ok_or_else(|| {
                    format!("route.open response has no route_channel; {last_reply}")
                })?;
                let epoch = value["route_epoch"].as_u64().ok_or_else(|| {
                    format!("route.open response has no route_epoch; {last_reply}")
                })?;
                return Ok(Route {
                    channel: channel as u16,
                    epoch: epoch as u32,
                });
            }
            FrameType::Error => {
                let error: Value = serde_json::from_slice(&frame.body).map_err(|parse_error| {
                    format!("invalid route.open Error body ({parse_error}); {last_reply}")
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
                "route.open target remained unavailable through {CORRELATED_REPLY_TIMEOUT:?}; \
                 last reply: {last_reply}"
            ));
        }
        corr = corr.checked_add(1).ok_or_else(|| {
            format!("route.open correlation id overflow; last reply: {last_reply}")
        })?;
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Send a `proxy.status` request on the route and return the `result`.
pub async fn proxy_status(stream: &mut TcpStream, route: Route, corr: u64) -> Value {
    let body = raw_route_request(
        stream,
        route,
        corr,
        serde_json::json!({ "method": "proxy.status" }),
    )
    .await;
    body["result"].clone()
}

/// Send a `session.resolve` request for `instance_token` and return the `result`
/// (`{ session_id, last_traffic_ms }` or `{ session_id: null }`).
pub async fn session_resolve(
    stream: &mut TcpStream,
    route: Route,
    corr: u64,
    instance_token: &str,
) -> Value {
    let body = raw_route_request(
        stream,
        route,
        corr,
        serde_json::json!({
            "method": "session.resolve",
            "params": { "instance_token": instance_token }
        }),
    )
    .await;
    body["result"].clone()
}

/// Send a raw data-plane request on the route channel; returns the decoded body of
/// the terminal Response (panics on Error).
pub async fn raw_route_request(
    stream: &mut TcpStream,
    route: Route,
    corr: u64,
    body: Value,
) -> Value {
    let frame = raw_route_frame(stream, route, corr, body).await;
    match frame.header.ty {
        FrameType::Response => serde_json::from_slice(&frame.body).unwrap(),
        FrameType::Error => panic!(
            "route request returned error: {}",
            String::from_utf8_lossy(&frame.body)
        ),
        ty => panic!("unexpected route frame {ty:?}"),
    }
}

/// Like [`raw_route_request`] but returns the raw terminal frame (Response OR
/// Error) for callers asserting the error contract.
pub async fn raw_route_frame(
    stream: &mut TcpStream,
    route: Route,
    corr: u64,
    body: Value,
) -> Frame {
    let frame = Frame::build(
        FrameType::Request,
        Flags::new(false, Priority::Interactive, false),
        route.channel,
        route.epoch,
        corr,
        serde_json::to_vec(&body).unwrap(),
    )
    .unwrap();
    write_frame(stream, &frame).await.unwrap();
    let deadline = Instant::now() + CORRELATED_REPLY_TIMEOUT;
    let mut skipped: Vec<String> = Vec::new();
    loop {
        let frame = read_frame_timeout(stream).await;
        if frame.header.corr == corr
            && matches!(frame.header.ty, FrameType::Response | FrameType::Error)
        {
            return frame;
        }
        skipped.push(describe(&frame));
        assert!(
            Instant::now() < deadline,
            "no route reply for corr={corr} on channel {} within \
             {CORRELATED_REPLY_TIMEOUT:?}; saw {} other frame(s) meanwhile: [{}]",
            route.channel,
            skipped.len(),
            skipped.join(", ")
        );
    }
}

#[cfg(test)]
mod route_open_retry_tests {
    use super::*;

    async fn scripted_consumer(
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
        let (mut client, server) = scripted_consumer(vec![
            (
                FrameType::Error,
                serde_json::json!({
                    "code": "target_unavailable",
                    "message": "module has no live forwarding connection",
                }),
            ),
            (
                FrameType::Response,
                serde_json::json!({ "route_channel": 12, "route_epoch": 3 }),
            ),
        ])
        .await;

        let result = route_open_until(
            &mut client,
            Path::new("/project"),
            "retry-test",
            40,
            Instant::now() + Duration::from_secs(30),
        )
        .await;
        assert!(
            result.is_ok(),
            "route.open did not retry target_unavailable: {result:?}"
        );
        let route = result.unwrap();

        assert_eq!(route.channel, 12);
        assert_eq!(route.epoch, 3);
        assert_eq!(server.await.unwrap(), 2, "route.open was not retried once");
    }

    #[tokio::test]
    async fn route_open_does_not_retry_other_error_codes() {
        let (mut client, server) = scripted_consumer(vec![(
            FrameType::Error,
            serde_json::json!({ "code": "unknown_method", "message": "not a route error" }),
        )])
        .await;

        let error = route_open_until(
            &mut client,
            Path::new("/project"),
            "no-retry-test",
            50,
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
