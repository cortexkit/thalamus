#![deny(unsafe_code)]
//! Measurement-only experiments. All listeners and stores are disposable; fatal
//! runtime cases execute in child test processes so they cannot kill the runner.

mod common;
#[path = "support/pinned_daemon.rs"]
mod pinned_daemon;
#[path = "support/process_listing.rs"]
mod process_listing;

use cortexkit_test_support::ckdev_binary;
use std::{
    io::{Read, Write},
    net::{SocketAddr, TcpStream as StdStream},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Barrier, Mutex,
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    runtime::Builder,
};

fn rig(label: &str) -> PathBuf {
    let path = common::unique_temp_dir(label);
    common::create_private_dir_all(&path).unwrap();
    path
}

fn wait_file(path: &Path, child: &mut Child) {
    let deadline = Instant::now() + Duration::from_secs(15);
    while !path.exists() {
        assert!(
            child.try_wait().unwrap().is_none(),
            "child exited before {}",
            path.display()
        );
        assert!(Instant::now() < deadline, "waiting for {}", path.display());
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn sample(addr: SocketAddr, n: usize) -> Vec<u128> {
    assert_ne!(addr.port(), 8378, "never probe the production proxy port");
    (0..n)
        .map(|_| {
            let start = Instant::now();
            let mut stream = StdStream::connect_timeout(&addr, Duration::from_secs(1)).unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(1)))
                .unwrap();
            stream
                .set_write_timeout(Some(Duration::from_secs(1)))
                .unwrap();
            stream.write_all(b"ping").unwrap();
            let mut reply = [0; 4];
            stream.read_exact(&mut reply).unwrap();
            assert_eq!(&reply, b"pong");
            start.elapsed().as_micros()
        })
        .collect()
}

fn numbers(label: &str, mut values: Vec<u128>) {
    values.sort_unstable();
    println!(
        "MEASURE {label} n={} p50_us={} p99_us={} max_us={}",
        values.len(),
        values[values.len() / 2],
        values[(values.len() * 99 / 100).min(values.len() - 1)],
        values.last().unwrap()
    );
}

struct KillChild(Child);

impl std::ops::Deref for KillChild {
    type Target = Child;
    fn deref(&self) -> &Child {
        &self.0
    }
}
impl std::ops::DerefMut for KillChild {
    fn deref_mut(&mut self) -> &mut Child {
        &mut self.0
    }
}
impl Drop for KillChild {
    fn drop(&mut self) {
        terminate_child(&mut self.0);
        let _ = self.0.wait();
    }
}

fn terminate_child(child: &mut Child) {
    if child.try_wait().ok().flatten().is_some() {
        return;
    }
    let _ = Command::new("/bin/kill")
        .args(["-TERM", "--", &child.id().to_string()])
        .status();
    let grace_deadline = Instant::now() + Duration::from_millis(100);
    while Instant::now() < grace_deadline {
        if child.try_wait().ok().flatten().is_some() {
            return;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    // Runtime children may be spinning or deadlocked, so the grace period must end
    // with an uncatchable signal before waiting to reap the process.
    let _ = child.kill();
}

fn child_process(mode: &str, path: &Path) -> KillChild {
    let child = Command::new(std::env::current_exe().unwrap())
        .args(["--ignored", "--exact", "runtime_child", "--nocapture"])
        .env("SPLIT_SPIKE_MODE", mode)
        .env("SPLIT_SPIKE_RIG", path)
        .stdout(Stdio::from(
            std::fs::File::create(path.join("child.log")).unwrap(),
        ))
        .stderr(Stdio::from(
            std::fs::File::create(path.join("child.err")).unwrap(),
        ))
        .spawn()
        .unwrap();
    KillChild(child)
}

#[test]
fn separate_runtimes_measurement() {
    for mode in [
        "block",
        "spin",
        "deadlock",
        "panic",
        "blocking-panic",
        "stack-overflow",
    ] {
        let path = rig(&format!("harness-runtime-{mode}"));
        let mut child = child_process(mode, &path);
        wait_file(&path.join("addr"), &mut child);
        let addr: SocketAddr = std::fs::read_to_string(path.join("addr"))
            .unwrap()
            .parse()
            .unwrap();
        numbers(&format!("{mode}/baseline"), sample(addr, 100));
        std::fs::write(path.join("start"), b"start").unwrap();
        wait_file(&path.join("ready"), &mut child);
        if mode == "stack-overflow" {
            let deadline = Instant::now() + Duration::from_secs(5);
            loop {
                if let Some(status) = child.try_wait().unwrap() {
                    assert!(!status.success());
                    let error = std::fs::read_to_string(path.join("child.err")).unwrap();
                    assert!(error.contains("stack overflow"), "{error}");
                    let listener_survived =
                        StdStream::connect_timeout(&addr, Duration::from_millis(250)).is_ok();
                    assert!(!listener_survived);
                    println!("MEASURE stack-overflow exit={status} listener_survived={listener_survived} evidence={}", path.display());
                    break;
                }
                assert!(Instant::now() < deadline, "overflow child did not exit");
                std::thread::sleep(Duration::from_millis(5));
            }
        } else {
            numbers(&format!("{mode}/active"), sample(addr, 100));
            if mode.contains("panic") {
                wait_file(&path.join("outcome"), &mut child);
                assert_eq!(
                    std::fs::read_to_string(path.join("outcome")).unwrap(),
                    "join-error-panic"
                );
            }
            println!(
                "MEASURE {mode} listener_survived=true evidence={}",
                path.display()
            );
            child.kill().unwrap();
            child.wait().unwrap();
        }
    }
}

#[inline(never)]
#[allow(unconditional_recursion)]
fn overflow(depth: usize) -> usize {
    let pad = std::hint::black_box([depth as u8; 4096]);
    let next = overflow(std::hint::black_box(depth + 1));
    next + std::hint::black_box(pad[depth % pad.len()] as usize)
}

#[test]
#[ignore = "child entry point, invoked only by separate_runtimes_measurement"]
fn runtime_child() {
    let Ok(mode) = std::env::var("SPLIT_SPIKE_MODE") else {
        return;
    };
    let path = PathBuf::from(std::env::var_os("SPLIT_SPIKE_RIG").unwrap());
    let wire = Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let listener = wire.block_on(TcpListener::bind("127.0.0.1:0")).unwrap();
    let addr = listener.local_addr().unwrap();
    wire.spawn(async move {
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            tokio::spawn(async move {
                let mut request = [0; 4];
                stream.read_exact(&mut request).await.unwrap();
                assert_eq!(&request, b"ping");
                stream.write_all(b"pong").await.unwrap();
            });
        }
    });
    std::fs::write(path.join("addr"), addr.to_string()).unwrap();
    while !path.join("start").exists() {
        std::thread::sleep(Duration::from_millis(5));
    }
    let harness = Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(2)
        .thread_stack_size(64 * 1024)
        .enable_all()
        .build()
        .unwrap();
    match mode.as_str() {
        "block" | "spin" => {
            let ready = Arc::new(Barrier::new(3));
            for _ in 0..2 {
                let ready = ready.clone();
                let mode = mode.clone();
                harness.spawn(async move {
                    ready.wait();
                    loop {
                        if mode == "block" {
                            std::thread::sleep(Duration::from_secs(60));
                        } else {
                            std::hint::spin_loop();
                        }
                    }
                });
            }
            ready.wait();
        }
        "deadlock" => {
            let a = Arc::new(Mutex::new(()));
            let b = Arc::new(Mutex::new(()));
            let ready = Arc::new(Barrier::new(3));
            for (first, second) in [(a.clone(), b.clone()), (b, a)] {
                let ready = ready.clone();
                harness.spawn(async move {
                    let _first = first.lock().unwrap();
                    ready.wait();
                    let _second = second.lock().unwrap();
                });
            }
            ready.wait();
        }
        "panic" | "blocking-panic" => {
            let result = harness.block_on(async {
                if mode == "panic" {
                    tokio::spawn(async { panic!("harness task panic") }).await
                } else {
                    tokio::task::spawn_blocking(|| panic!("harness blocking panic")).await
                }
            });
            assert!(result.unwrap_err().is_panic());
            std::fs::write(path.join("outcome"), "join-error-panic").unwrap();
        }
        "stack-overflow" => {
            std::fs::write(path.join("ready"), b"ready").unwrap();
            harness.spawn_blocking(|| {
                std::thread::sleep(Duration::from_millis(30));
                overflow(0);
            });
        }
        _ => panic!("unknown runtime mode"),
    }
    std::fs::write(path.join("ready"), b"ready").unwrap();
    loop {
        std::thread::park();
    }
}

fn descriptor(path: &Path, namespace: &str) -> cortexkit_store::StorageDescriptor {
    cortexkit_store::StorageDescriptor {
        module_id: common::MODULE_ID.to_string(),
        storage_namespace: namespace.to_string(),
        isolation: cortexkit_store::Isolation::Module,
        backend: cortexkit_store::StorageBackend::Sqlite {
            path: path.to_string_lossy().into_owned(),
        },
    }
}

#[test]
fn two_store_files_measurement() {
    use cortexkit_store::{open_sqlite, Migration, StoreError};
    let path = rig("harness-two-stores");
    let wire_desc = descriptor(&path.join("store.db"), "default");
    let wire = open_sqlite(&wire_desc).unwrap();
    let harness_lease_desc = descriptor(&path.join("harness.db"), "default");
    assert!(matches!(
        open_sqlite(&harness_lease_desc),
        Err(StoreError::Lease(_))
    ));
    // cortexkit-store records a database's module and namespace before checking its
    // lease, so a rejected default-namespace open still binds harness.db to default.
    let harness_desc = descriptor(&path.join("harness-spike.db"), "harness");
    let harness = open_sqlite(&harness_desc).unwrap();
    let wire_migration = [Migration {
        version: 1,
        statements: "CREATE TABLE wire_rows (v TEXT);",
    }];
    let harness_migrations = [
        Migration {
            version: 1,
            statements: "CREATE TABLE delivery (v TEXT);",
        },
        Migration {
            version: 2,
            statements: "ALTER TABLE delivery ADD COLUMN receipt TEXT;",
        },
    ];
    wire.migrate("wire_spike", &wire_migration).unwrap();
    harness
        .migrate("harness_spike", &harness_migrations)
        .unwrap();
    for (name, store) in [("wire", &wire), ("harness", &harness)] {
        let start = Instant::now();
        for _ in 0..100 {
            store.with_conn_fenced(|tx| tx.execute_batch("CREATE TABLE IF NOT EXISTS probe (v INTEGER); INSERT INTO probe VALUES (1);")).unwrap();
        }
        println!(
            "MEASURE store/{name} fenced_writes=100 total_us={} epoch={}",
            start.elapsed().as_micros(),
            store.epoch()
        );
    }
    let lease_count = std::fs::read_dir(&path)
        .unwrap()
        .filter_map(Result::ok)
        .filter(|p| p.path().extension().is_some_and(|e| e == "lease"))
        .count();
    assert_eq!(lease_count, 2);
    for (name, desc) in [("wire", &wire_desc), ("harness", &harness_desc)] {
        let output = Command::new(std::env::current_exe().unwrap())
            .args(["--ignored", "--exact", "store_child", "--nocapture"])
            .env(
                "SPLIT_STORE_DESCRIPTOR",
                serde_json::to_string(desc).unwrap(),
            )
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(
            String::from_utf8_lossy(&output.stdout).contains("second-process-open=lease-rejected")
        );
        println!("MEASURE store/{name} second-process-open=lease-rejected");
    }
    // The persisted fence is checked before the user closure, not merely at open.
    let old_epoch = harness.epoch();
    harness
        .with_conn(|c| {
            c.execute(
                "UPDATE cortexkit_fence SET epoch = epoch + 1 WHERE id = 0",
                [],
            )
        })
        .unwrap();
    let closure_ran = AtomicBool::new(false);
    assert!(matches!(harness.with_conn_fenced(|tx| {
        closure_ran.store(true, Ordering::SeqCst);
        tx.execute("INSERT INTO probe VALUES (99)", [])
    }), Err(StoreError::Fenced { holder_epoch, db_epoch }) if holder_epoch == old_epoch && db_epoch == old_epoch + 1));
    assert!(!closure_ran.load(Ordering::SeqCst));
    let count: i64 = harness
        .with_conn(|c| c.query_row("SELECT count(*) FROM probe", [], |r| r.get(0)))
        .unwrap();
    assert_eq!(count, 100);
    wire.with_conn_fenced(|tx| tx.execute("INSERT INTO probe VALUES (2)", []))
        .unwrap();
    drop(harness);
    let reopened = open_sqlite(&harness_desc).unwrap();
    assert!(reopened.epoch() > old_epoch);
    reopened
        .with_conn_fenced(|tx| tx.execute("INSERT INTO probe VALUES (2)", []))
        .unwrap();
    let recorded: Vec<String> = reopened
        .with_conn(|c| {
            let mut stmt = c.prepare(
                "SELECT namespace || ':' || version FROM cortexkit_schema_version ORDER BY version",
            )?;
            let rows = stmt.query_map([], |r| r.get(0))?.collect();
            rows
        })
        .unwrap();
    assert_eq!(recorded, ["harness_spike:1", "harness_spike:2"]);
    // The database stores its module and namespace owner before checking the lease;
    // a different namespace is refused for mismatched ownership even if its lease key
    // differs.
    let alias_desc = descriptor(&path.join("store.db"), "wrong-alias");
    let alias = Command::new(std::env::current_exe().unwrap())
        .args(["--ignored", "--exact", "store_child", "--nocapture"])
        .env(
            "SPLIT_STORE_DESCRIPTOR",
            serde_json::to_string(&alias_desc).unwrap(),
        )
        .env("SPLIT_ALIAS_OPEN", "1")
        .output()
        .unwrap();
    assert!(
        alias.status.success(),
        "{}",
        String::from_utf8_lossy(&alias.stderr)
    );
    let alias_stdout = String::from_utf8_lossy(&alias.stdout);
    let alias_error = alias_stdout
        .lines()
        .find_map(|line| {
            line.split_once("alias-second-process-open=ownership-rejected error=")
                .map(|(_, error)| error)
        })
        .expect("the child reports the ownership refusal");
    assert!(
        alias_error.starts_with("database ownership mismatch:"),
        "{alias_error}"
    );
    println!("MEASURE store same-dir/default-second-file=lease-rejected distinct-namespace-files=open leases={lease_count} fence-closure-ran=false same-file/different-namespace=refused error={alias_error} evidence={}", path.display());
}

#[test]
#[ignore = "child entry point, invoked only by two_store_files_measurement"]
fn store_child() {
    let Ok(raw) = std::env::var("SPLIT_STORE_DESCRIPTOR") else {
        return;
    };
    let desc = serde_json::from_str(&raw).unwrap();
    if std::env::var_os("SPLIT_ALIAS_OPEN").is_some() {
        let error = match cortexkit_store::open_sqlite(&desc) {
            Err(error @ cortexkit_store::StoreError::OwnershipMismatch { .. }) => error,
            Err(error) => panic!("unexpected namespace-alias open error: {error}"),
            Ok(_) => panic!("a different namespace unexpectedly opened the database"),
        };
        let error = error.to_string();
        let expected = format!(
            "database ownership mismatch: recorded owner ({:?}, {:?}), requested owner ({:?}, {:?})",
            desc.module_id, "default", desc.module_id, desc.storage_namespace
        );
        assert_eq!(error, expected);
        println!("alias-second-process-open=ownership-rejected error={error}");
        return;
    }
    assert!(matches!(
        cortexkit_store::open_sqlite(&desc),
        Err(cortexkit_store::StoreError::Lease(_))
    ));
    println!("second-process-open=lease-rejected");
}

struct DaemonRig {
    child: tokio::process::Child,
    group: u32,
    path: PathBuf,
    connection: PathBuf,
}

impl DaemonRig {
    fn signal_group_if_leader_running(&mut self, signal: libc::c_int) {
        let group = self.group;
        let _ = signal_if_leader_running(
            || self.child.try_wait().map(|status| status.is_none()),
            || signal_process_group(group, signal),
        );
    }
}

impl Drop for DaemonRig {
    fn drop(&mut self) {
        let marker = self.path.to_string_lossy().into_owned();
        self.signal_group_if_leader_running(libc::SIGTERM);
        signal_marked_processes(&marker, libc::SIGTERM);
        std::thread::sleep(Duration::from_millis(100));
        self.signal_group_if_leader_running(libc::SIGKILL);
        signal_marked_processes(&marker, libc::SIGKILL);
        let _ = self.child.start_kill();
        loop {
            match self.child.try_wait() {
                Ok(Some(_)) | Err(_) => break,
                Ok(None) => std::thread::sleep(Duration::from_millis(5)),
            }
        }
        println!("MEASURE daemon evidence={}", self.path.display());
    }
}

fn signal_if_leader_running(
    leader_is_running: impl FnOnce() -> std::io::Result<bool>,
    signal_group: impl FnOnce() -> std::io::Result<()>,
) -> std::io::Result<bool> {
    if !leader_is_running()? {
        return Ok(false);
    }
    signal_group()?;
    Ok(true)
}

#[allow(unsafe_code)]
fn signal_process_group(group: u32, signal: libc::c_int) -> std::io::Result<()> {
    // SAFETY: killpg accepts integer identifiers; the group belongs to the live child.
    if unsafe { libc::killpg(group as libc::pid_t, signal) } == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

#[test]
fn daemon_rig_does_not_signal_group_after_leader_reaped() {
    let mut leader = Command::new("/bin/sleep").arg("30").spawn().unwrap();
    let mut signal_attempts = 0;
    let signalled_while_running = signal_if_leader_running(
        || leader.try_wait().map(|status| status.is_none()),
        || {
            signal_attempts += 1;
            Ok(())
        },
    )
    .unwrap();
    assert!(signalled_while_running);
    assert_eq!(signal_attempts, 1);

    leader.kill().unwrap();
    leader.wait().unwrap();
    let signalled_after_reap = signal_if_leader_running(
        || leader.try_wait().map(|status| status.is_none()),
        || {
            signal_attempts += 1;
            Ok(())
        },
    )
    .unwrap();
    assert!(!signalled_after_reap);
    assert_eq!(
        signal_attempts, 1,
        "a reaped leader's process group must not be signalled"
    );
}

async fn daemon_rig(program: Option<PathBuf>, extra_env: serde_json::Value) -> DaemonRig {
    let path = rig("harness-split-daemon");
    common::create_private_dir_all(&path.join("config/cortexkit")).unwrap();
    common::create_private_dir_all(&path.join("runtime")).unwrap();
    let daemon_bin = ckdev_binary(pinned_daemon::build_ck_subc());
    let synthetic = program.is_some();
    let staged_gateway = ckdev_binary(env!("CARGO_BIN_EXE_ck-thalamus"));
    let gateway = program.unwrap_or(staged_gateway);
    let mut env = serde_json::json!({
        "AIPROXY_LISTEN": "127.0.0.1:0", "AIPROXY_STATE_DIR": path.join("state"),
        "AIPROXY_CAPTURE_DIR": path.join("captures"), "AIPROXY_TRANSFORM_TARGET": "",
        "AIPROXY_UPSTREAM_HTTP": "127.0.0.1:1",
    });
    env.as_object_mut()
        .unwrap()
        .extend(extra_env.as_object().unwrap().clone());
    let config = serde_json::json!({"version":1,
        "storage":{"backend":"sqlite","data_home":path.join("data")},
        "modules":{"thalamus":{"program":gateway,"reserved":!synthetic,"args":[],"env":env}}
    });
    std::fs::write(
        path.join("config/cortexkit/subc.jsonc"),
        serde_json::to_vec_pretty(&config).unwrap(),
    )
    .unwrap();
    let mut command = tokio::process::Command::new(daemon_bin);
    command
        .process_group(0)
        .env("XDG_CONFIG_HOME", path.join("config"))
        .env("XDG_RUNTIME_DIR", path.join("runtime"))
        .env("XDG_DATA_HOME", path.join("data"))
        .env("SUBC_PORT", "0")
        .stdout(std::fs::File::create(path.join("daemon.stdout")).unwrap())
        .stderr(std::fs::File::create(path.join("daemon.stderr")).unwrap())
        .kill_on_drop(true);
    common::isolate_child_homes(command.as_std_mut(), &path);
    common::set_test_child_umask(command.as_std_mut());
    let child = command.spawn().unwrap();
    let group = child.id().unwrap();
    let connection = path.join("runtime/subc-connection.json");
    let mut daemon = DaemonRig {
        child,
        group,
        path,
        connection,
    };
    let deadline = Instant::now() + common::DAEMON_START_TIMEOUT;
    while !daemon.connection.exists() {
        assert!(
            Instant::now() < deadline,
            "daemon did not publish connection file"
        );
        assert!(
            daemon.child.try_wait().unwrap().is_none(),
            "daemon exited before publishing its connection file"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let mut witness = common::connect_consumer(&daemon.connection).await;
    let frame = common::control_rpc(
        &mut witness,
        900,
        serde_json::json!({"op":"supervisor.provenance"}),
    )
    .await;
    assert_eq!(
        frame.header.ty,
        subc_protocol::FrameType::Response,
        "{}",
        String::from_utf8_lossy(&frame.body)
    );
    let provenance: serde_json::Value = serde_json::from_slice(&frame.body).unwrap();
    assert_eq!(
        provenance["daemon"]["daemon_build"]["build_git_sha"],
        pinned_daemon::pinned_revision()
    );
    println!(
        "MEASURE pinned-daemon build_git_sha={}",
        provenance["daemon"]["daemon_build"]["build_git_sha"]
    );
    daemon
}

async fn send_route(
    stream: &mut tokio::net::TcpStream,
    route: common::Route,
    corr: u64,
    body: serde_json::Value,
) {
    let frame = subc_protocol::Frame::build(
        subc_protocol::FrameType::Request,
        subc_protocol::Flags::new(false, subc_protocol::Priority::Interactive, false),
        route.channel,
        route.epoch,
        corr,
        serde_json::to_vec(&body).unwrap(),
    )
    .unwrap();
    subc_transport::write_frame(stream, &frame).await.unwrap();
}

async fn correlated(stream: &mut tokio::net::TcpStream, corr: u64) -> subc_protocol::Frame {
    loop {
        let frame = subc_transport::read_frame(stream)
            .await
            .unwrap()
            .expect("connection remains open");
        if frame.header.corr == corr {
            return frame;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires read-only pinned ck-subc on macOS and loopback ports"]
async fn real_gateway_slow_store_op_measurement() {
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_addr = upstream.local_addr().unwrap();
    let upstream_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let calls = upstream_calls.clone();
    let upstream_task = tokio::spawn(async move {
        loop {
            let (mut stream, _) = upstream.accept().await.unwrap();
            calls.fetch_add(1, Ordering::SeqCst);
            let _ = stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
                .await;
        }
    });
    let daemon = daemon_rig(None, serde_json::json!({
        "AIPROXY_TRANSFORM_TARGET":"harness-spike-absent-mc", "AIPROXY_UPSTREAM_HTTP":upstream_addr.to_string()
    })).await;
    let mut enqueue = common::connect_consumer(&daemon.connection).await;
    common::wait_for_catalog(&mut enqueue, common::MODULE_ID, common::SETUP_TIMEOUT).await;
    let eroute = common::route_open(&mut enqueue, &daemon.path, "enqueue", 1).await;
    let status = common::proxy_status(&mut enqueue, eroute, 2).await;
    assert_eq!(status["storage"]["descriptor_source"], "daemon");
    assert_eq!(status["storage"]["ok"], true);
    let wire_path = Path::new(status["storage"]["store_path"].as_str().unwrap());
    // Each database records one namespace, so keep the slow-operation harness writer
    // in a separate file from the gateway's store.
    let harness_desc = descriptor(
        &wire_path.parent().unwrap().join("harness-spike.db"),
        "harness",
    );
    let harness = cortexkit_store::open_sqlite(&harness_desc).unwrap();
    harness
        .migrate(
            "harness_spike",
            &[cortexkit_store::Migration {
                version: 1,
                statements: "CREATE TABLE delivery (v INTEGER);",
            }],
        )
        .unwrap();
    let addr: SocketAddr = status["bound_addr"].as_str().unwrap().parse().unwrap();
    assert_ne!(addr.port(), 8378);
    let mut query = common::connect_consumer(&daemon.connection).await;
    let qroute = common::route_open(&mut query, &daemon.path, "query", 3).await;
    let mut health = common::connect_consumer(&daemon.connection).await;
    let mut binds = common::connect_consumer(&daemon.connection).await;
    let mut lock = KillChild(Command::new("python3").args(["-u", "-c",
        "import sqlite3,sys; c=sqlite3.connect(sys.argv[1]); c.execute('BEGIN IMMEDIATE'); print('locked',flush=True); sys.stdin.readline(); c.rollback()",
        status["storage"]["store_path"].as_str().unwrap()])
        .stdin(Stdio::piped()).stdout(Stdio::piped()).spawn().unwrap());
    let mut line = String::new();
    std::io::BufRead::read_line(
        &mut std::io::BufReader::new(lock.stdout.take().unwrap()),
        &mut line,
    )
    .unwrap();
    let lock_started = Instant::now();
    assert_eq!(line.trim(), "locked");
    send_route(&mut enqueue, eroute, 10, serde_json::json!({"method":"session.command.enqueue","params":{"instance_token":"split-spike","command":"wrapup"}})).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    // session.resolve can answer while session.command.enqueue waits for SQLite:
    // the routed enqueue handler does not serialize every routed operation.
    let start = Instant::now();
    let resolved = common::session_resolve(&mut query, qroute, 11, "unknown-spike").await;
    assert!(resolved["session_id"].is_null());
    println!(
        "MEASURE actual/enqueue-blocked/session.resolve latency_us={}",
        start.elapsed().as_micros()
    );
    let start = Instant::now();
    let _ = common::route_open(&mut binds, &daemon.path, "before-health", 12).await;
    println!(
        "MEASURE actual/enqueue-blocked/route.open-before-health latency_us={}",
        start.elapsed().as_micros()
    );
    let query_task = tokio::spawn(async move {
        let start = Instant::now();
        let result = common::proxy_status(&mut query, qroute, 13).await;
        assert!(result["bound_addr"].is_string());
        start.elapsed().as_micros()
    });
    let health_task = tokio::spawn(async move {
        let start = Instant::now();
        let frame = common::control_rpc(
            &mut health,
            14,
            serde_json::json!({"op":"supervisor.health_probe","module_id":"thalamus"}),
        )
        .await;
        (
            start.elapsed().as_micros(),
            String::from_utf8_lossy(&frame.body).into_owned(),
        )
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    let bind_project = daemon.path.clone();
    let bind_task = tokio::spawn(async move {
        let start = Instant::now();
        let frame = common::control_rpc(&mut binds, 15, serde_json::json!({"op":"route.open","target":subc_protocol::RouteTarget::ManagementSurface { module_id:"thalamus".into() },"identity":subc_protocol::BindIdentity::new(bind_project, "thalamus-e2e", "during-health")})).await;
        (
            start.elapsed().as_micros(),
            String::from_utf8_lossy(&frame.body).into_owned(),
        )
    });
    let start = Instant::now();
    for _ in 0..100 {
        harness
            .with_conn_fenced(|tx| tx.execute("INSERT INTO delivery VALUES (1)", []))
            .unwrap();
    }
    println!(
        "MEASURE actual/harness-spike.db fenced_writes=100 total_us={} while-store.db-locked=true",
        start.elapsed().as_micros()
    );
    let project = daemon.path.clone();
    let request_task = tokio::spawn(async move { http_refusal_samples(addr, &project, 1).await });
    tokio::time::sleep(Duration::from_millis(1500)).await;
    println!(
        "MEASURE actual/store.db-lock-held_us={}",
        lock_started.elapsed().as_micros()
    );
    lock.stdin.take().unwrap().write_all(b"release\n").unwrap();
    lock.wait().unwrap();
    let frame = correlated(&mut enqueue, 10).await;
    assert_eq!(frame.header.ty, subc_protocol::FrameType::Response);
    numbers(
        "actual/cc-refusal-during-wire-store-lock",
        request_task.await.unwrap(),
    );
    numbers(
        "actual/cc-refusal-after-release",
        http_refusal_samples(addr, &daemon.path, 20).await,
    );
    assert_eq!(
        upstream_calls.load(Ordering::SeqCst),
        0,
        "unmanaged Claude Code turns must not reach upstream"
    );
    let status_latency = query_task.await.unwrap();
    assert!(
        status_latency >= 1_000_000,
        "store lock was not reached by proxy.status"
    );
    println!("MEASURE actual/proxy.status latency_us={status_latency}");
    let (latency, reply) = health_task.await.unwrap();
    println!("MEASURE actual/health-probe latency_us={latency} reply={reply}");
    let (latency, reply) = bind_task.await.unwrap();
    println!("MEASURE actual/route.open-during-health latency_us={latency} reply={reply}");
    upstream_task.abort();
}

async fn http_refusal_samples(addr: SocketAddr, project: &Path, count: usize) -> Vec<u128> {
    let mut values = vec![];
    for _ in 0..count {
        let start = Instant::now();
        let response = tokio::time::timeout(Duration::from_secs(8), async {
            let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
            let body = serde_json::to_vec(&serde_json::json!({
                "model":"claude-haiku-4-5", "tools":[],
                "system":[{"type":"text","text":format!("- Primary working directory: {}", project.display())}],
                "messages":[{"role":"user","content":"split spike"}], "stream":true
            })).unwrap();
            let header = format!("POST /v1/messages?beta=true HTTP/1.1\r\nHost: loopback\r\nContent-Type: application/json\r\nX-Claude-Code-Session-Id: split-spike-session\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len());
            stream.write_all(header.as_bytes()).await.unwrap();
            stream.write_all(&body).await.unwrap();
            let mut response = vec![]; stream.read_to_end(&mut response).await.unwrap(); response
        }).await.unwrap();
        assert!(
            response.starts_with(b"HTTP/1.1 503"),
            "{}",
            String::from_utf8_lossy(&response)
        );
        values.push(start.elapsed().as_micros());
    }
    values
}

fn control_manifest() -> subc_protocol::manifest::ModuleManifest {
    use subc_protocol::manifest::*;
    ModuleManifest::builder("thalamus", "0.0.0")
        .provides(vec![ProviderRole::ManagementSurface {
            operations: vec![ManagementOperation {
                name: "proxy.status".into(),
                kind: ManagementOperationKind::Query,
                description: None,
            }],
            config_schema: serde_json::json!({"type":"object"}),
            observability: vec![],
            identity_scope: vec![IdentityScope::Project, IdentityScope::Session],
            concurrency: Concurrency::ModuleManaged,
        }])
        .provenance(Some(
            build_provenance_from_source(BuildGitShaSource::NeverDerived, None, None).unwrap(),
        ))
        .build()
}

async fn reply(
    tx: &tokio::sync::mpsc::Sender<subc_protocol::Frame>,
    frame: subc_protocol::Frame,
    body: serde_json::Value,
) {
    let response = subc_protocol::Frame::build_with_version(
        frame.header.ver,
        subc_protocol::FrameType::Response,
        frame.header.flags,
        frame.header.channel,
        frame.header.epoch,
        frame.header.corr,
        serde_json::to_vec(&body).unwrap(),
    )
    .unwrap();
    tx.send(response).await.unwrap();
}

async fn synthetic_health(mode: String, path: PathBuf) -> serde_json::Value {
    if path.join("start").exists() {
        std::fs::write(path.join("entered"), b"entered").unwrap();
        if mode == "serial-slow" {
            tokio::time::sleep(Duration::from_secs(2)).await;
        } else {
            std::future::pending::<()>().await;
        }
    }
    serde_json::json!({"op":"health.check", "status":"degraded", "detail":"harness degraded; wire ok",
        "metrics":{"domains":{"wire":{"status":"ok"},"harness":{"status":"degraded"}}}})
}

#[test]
#[ignore = "supervised synthetic control-loop child; invoked by control_connection_measurement"]
fn control_child() {
    let Ok(connection) = std::env::var("SPLIT_SUBC") else {
        return;
    };
    let mode = std::env::var("SPLIT_CONTROL_MODE").unwrap();
    let path = PathBuf::from(std::env::var_os("SPLIT_CONTROL_RIG").unwrap());
    let wire = Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let listener = wire.block_on(TcpListener::bind("127.0.0.1:0")).unwrap();
    let addr = listener.local_addr().unwrap();
    wire.spawn(async move {
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            tokio::spawn(async move {
                let mut request = [0; 4];
                stream.read_exact(&mut request).await.unwrap();
                stream.write_all(b"pong").await.unwrap();
            });
        }
    });
    let control = Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    control.block_on(async {
        let conn = subc_transport::connection_file::read(Path::new(&connection)).unwrap();
        let endpoint = &conn.endpoints[0];
        let mut stream = tokio::net::TcpStream::connect((endpoint.host.as_str(), endpoint.port)).await.unwrap();
        subc_transport::authenticate_client(&mut stream, &conn, Duration::from_secs(2)).await.unwrap();
        let (mut reader, mut writer) = stream.into_split();
        let (tx, mut rx) = tokio::sync::mpsc::channel::<subc_protocol::Frame>(64);
        tokio::spawn(async move {
            while let Some(frame) = rx.recv().await { subc_transport::write_frame(&mut writer, &frame).await.unwrap(); }
        });
        let hello = subc_protocol::ModuleHelloBody { manifest: control_manifest(), protocol_ver: subc_protocol::PROTOCOL_VERSION,
            control_ops: Some(vec!["health.check".into()]), launch_nonce: None };
        tx.send(subc_protocol::Frame::build(subc_protocol::FrameType::Hello,
            subc_protocol::Flags::new(false, subc_protocol::Priority::Passive, false), 0, 0, 1,
            serde_json::to_vec(&hello).unwrap()).unwrap()).await.unwrap();
        let ack = subc_transport::read_frame(&mut reader).await.unwrap().unwrap();
        assert_eq!(ack.header.ty, subc_protocol::FrameType::HelloAck, "{}", String::from_utf8_lossy(&ack.body));
        // Like main.rs, await channel-0 handlers before reading the next frame,
        // but spawn routed requests. The status payload and health work are synthetic;
        // no production store, transform pipeline, or status snapshot is implemented.
        while let Some(frame) = subc_transport::read_frame(&mut reader).await.unwrap() {
            match frame.header.ty {
                subc_protocol::FrameType::Ping => {
                    let pong = subc_protocol::Frame::build_with_version(frame.header.ver, subc_protocol::FrameType::Pong,
                        frame.header.flags, 0, frame.header.epoch, frame.header.corr, vec![]).unwrap();
                    tx.send(pong).await.unwrap();
                }
                subc_protocol::FrameType::Request if frame.header.channel == 0 => {
                    let body: serde_json::Value = serde_json::from_slice(&frame.body).unwrap();
                    if body["op"] == "route.bind" {
                        reply(&tx, frame, serde_json::to_value(subc_protocol::session::ModuleControlResponse::RouteBindAck {}).unwrap()).await;
                    } else if body["op"] == "health.check" {
                        let work = synthetic_health(mode.clone(), path.clone());
                        if mode == "dispatch-hang" {
                            let tx = tx.clone();
                            tokio::spawn(async move {
                                let result = tokio::time::timeout(Duration::from_millis(200), work).await.unwrap_or_else(|_| {
                                    serde_json::json!({"op":"health.check","status":"degraded","detail":"harness deadline; wire ok",
                                        "metrics":{"domains":{"wire":{"status":"ok"},"harness":{"status":"degraded","reason":"deadline"}}}})
                                });
                                reply(&tx, frame, result).await;
                            });
                        } else {
                            reply(&tx, frame, work.await).await;
                        }
                    }
                }
                subc_protocol::FrameType::Request => {
                    let tx = tx.clone();
                    tokio::spawn(async move { reply(&tx, frame, serde_json::json!({"result":{"bound_addr":addr.to_string()}})).await; });
                }
                _ => {}
            }
        }
    });
}

#[allow(unsafe_code)]
fn signal_process(pid: u32, signal: libc::c_int) -> std::io::Result<()> {
    // SAFETY: kill accepts integer identifiers and sends only the requested signal.
    if unsafe { libc::kill(pid as libc::pid_t, signal) } == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

fn signal_marked_processes(marker: &str, signal: libc::c_int) {
    if let Some(pids) = process_ids_with_marker(marker) {
        for pid in pids {
            if pid != std::process::id() {
                let _ = signal_process(pid, signal);
            }
        }
    }
}

fn process_ids_with_marker(marker: &str) -> Option<Vec<u32>> {
    process_listing::process_listing(Path::new("/")).map(|listing| {
        listing
            .lines()
            .filter(|line| line.contains(marker))
            .filter_map(|line| line.split_whitespace().next()?.parse().ok())
            .collect()
    })
}

fn wait_for_process_marker(marker: &str, present: bool, timeout: Duration) -> Option<Vec<u32>> {
    let deadline = Instant::now() + timeout;
    loop {
        let pids = process_ids_with_marker(marker)?;
        if (!pids.is_empty()) == present || Instant::now() >= deadline {
            return Some(pids);
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn term_resistant_runtime_child(path: &Path, marker: &str) -> KillChild {
    let mut command = Command::new("/bin/sh");
    command
        .args(["-c", "trap '' TERM; exec \"$@\"", "split-spike-child"])
        .arg(std::env::current_exe().unwrap())
        .args(["--ignored", "--exact", "runtime_child", "--nocapture"])
        .env("SPLIT_SPIKE_MODE", "block")
        .env("SPLIT_SPIKE_RIG", path)
        .env("SPLIT_SPIKE_MARKER", marker)
        .stdout(Stdio::from(
            std::fs::File::create(path.join("child.log")).unwrap(),
        ))
        .stderr(Stdio::from(
            std::fs::File::create(path.join("child.err")).unwrap(),
        ));
    KillChild(command.spawn().unwrap())
}

#[test]
#[ignore = "opt-in process-child cleanup regression"]
fn control_child_dies_when_test_panics() {
    let path = rig("harness-control-child-panic");
    let marker = format!(
        "split-spike-panic-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let child = term_resistant_runtime_child(&path, &marker);
    let child_pid = child.id();
    let children = wait_for_process_marker(&marker, true, Duration::from_secs(5))
        .expect("kernel process listing was unavailable");
    assert_eq!(children, [child_pid], "expected one marked control child");

    let panic_thread = std::thread::spawn(move || {
        let _child = child;
        panic!("intentional panic to exercise child-guard cleanup");
    });
    let exited_during_unwind = wait_for_process_marker(&marker, false, Duration::from_secs(2))
        .is_some_and(|remaining| remaining.is_empty());
    if !exited_during_unwind {
        // Keep a failed regression from leaving its deliberately TERM-resistant child behind.
        let _ = Command::new("/bin/kill")
            .args(["-KILL", "--", &child_pid.to_string()])
            .status();
    }
    let panic_result = panic_thread.join();
    let child_gone = wait_for_process_marker(&marker, false, Duration::from_secs(2))
        .is_some_and(|remaining| remaining.is_empty());
    assert!(
        panic_result.is_err(),
        "the worker must unwind through the guard"
    );
    assert!(
        exited_during_unwind,
        "control child {child_pid} with marker {marker} survived test panic"
    );
    assert!(
        child_gone,
        "control child {child_pid} was not gone after cleanup"
    );
}

async fn open_raw(
    stream: &mut tokio::net::TcpStream,
    project: PathBuf,
    corr: u64,
) -> subc_protocol::Frame {
    common::control_rpc(
        stream,
        corr,
        serde_json::json!({"op":"route.open",
        "target":subc_protocol::RouteTarget::ManagementSurface { module_id:"thalamus".into() },
        "identity":subc_protocol::BindIdentity::new(project, "thalamus-e2e", "control-spike")}),
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires pinned macOS daemon; compares serial loop with bounded dispatch prototype"]
async fn control_connection_measurement() {
    use std::os::unix::fs::PermissionsExt;
    for mode in ["serial-slow", "serial-hang", "dispatch-hang"] {
        let path = rig(&format!("harness-control-{mode}"));
        let script = path.join("ckdev-control-spike");
        std::fs::write(&script, format!("#!/bin/sh\nexport SPLIT_SUBC=\"$2\"\nexec '{}' --ignored --exact control_child --nocapture\n", std::env::current_exe().unwrap().display())).unwrap();
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o700)).unwrap();
        let daemon = daemon_rig(
            Some(script),
            serde_json::json!({"SPLIT_CONTROL_RIG":path,"SPLIT_CONTROL_MODE":mode}),
        )
        .await;
        let mut query = common::connect_consumer(&daemon.connection).await;
        common::wait_for_catalog(&mut query, common::MODULE_ID, common::SETUP_TIMEOUT).await;
        let route = common::route_open(&mut query, &path, "query", 1).await;
        let status = common::proxy_status(&mut query, route, 2).await;
        let addr: SocketAddr = status["bound_addr"].as_str().unwrap().parse().unwrap();
        assert_ne!(addr.port(), 8378);
        let mut health = common::connect_consumer(&daemon.connection).await;
        let initial = common::control_rpc(
            &mut health,
            3,
            serde_json::json!({"op":"supervisor.health_probe","module_id":"thalamus"}),
        )
        .await;
        let initial: serde_json::Value = serde_json::from_slice(&initial.body).unwrap();
        assert_eq!(initial["status"], "degraded");
        assert_eq!(initial["metrics"]["domains"]["wire"]["status"], "ok");
        assert_eq!(
            initial["metrics"]["domains"]["harness"]["status"],
            "degraded"
        );
        println!("MEASURE synthetic/{mode}/domain-health reply={initial}");
        let mut binds = common::connect_consumer(&daemon.connection).await;
        std::fs::write(path.join("start"), b"start").unwrap();
        let health_task = tokio::spawn(async move {
            let start = Instant::now();
            let reply = common::control_rpc(
                &mut health,
                10,
                serde_json::json!({"op":"supervisor.health_probe","module_id":"thalamus"}),
            )
            .await;
            (
                start.elapsed().as_micros(),
                String::from_utf8_lossy(&reply.body).into_owned(),
            )
        });
        let deadline = Instant::now() + Duration::from_secs(5);
        while !path.join("entered").exists() {
            assert!(Instant::now() < deadline, "health handler was not reached");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let query_task = tokio::spawn(async move {
            let start = Instant::now();
            send_route(
                &mut query,
                route,
                11,
                serde_json::json!({"method":"proxy.status"}),
            )
            .await;
            let reply =
                tokio::time::timeout(Duration::from_secs(3), correlated(&mut query, 11)).await;
            (
                start.elapsed().as_micros(),
                reply.map(|f| String::from_utf8_lossy(&f.body).into_owned()),
            )
        });
        let project = path.clone();
        let bind_task = tokio::spawn(async move {
            let start = Instant::now();
            let frame =
                tokio::time::timeout(Duration::from_secs(3), open_raw(&mut binds, project, 12))
                    .await;
            (
                start.elapsed().as_micros(),
                frame.map(|f| (f.header.ty, String::from_utf8_lossy(&f.body).into_owned())),
            )
        });
        numbers(
            &format!("synthetic/{mode}/listener"),
            tokio::task::spawn_blocking(move || sample(addr, 100))
                .await
                .unwrap(),
        );
        let (qtime, query_reply) = query_task.await.unwrap();
        if mode == "serial-hang" {
            assert!(query_reply.is_err());
        } else {
            assert!(query_reply.is_ok());
        }
        println!("MEASURE synthetic/{mode}/proxy.status latency_us={qtime} reply={query_reply:?}");
        let (btime, bind_reply) = bind_task.await.unwrap();
        if mode == "dispatch-hang" {
            assert_eq!(
                bind_reply.as_ref().unwrap().0,
                subc_protocol::FrameType::Response
            );
        }
        if mode == "serial-hang" {
            assert!(bind_reply.is_err());
        }
        println!("MEASURE synthetic/{mode}/route.open latency_us={btime} reply={bind_reply:?}");
        let (htime, health_reply) = health_task.await.unwrap();
        println!("MEASURE synthetic/{mode}/health-probe latency_us={htime} reply={health_reply} control-evidence={}", path.display());
    }
}
