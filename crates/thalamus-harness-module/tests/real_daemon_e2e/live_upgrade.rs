use super::*;
use cortexkit_store_types::{Isolation, StorageBackend, StorageDescriptor};
use std::{
    os::unix::process::CommandExt,
    path::{Path, PathBuf},
};
use thalamus_harness::{process_identity::read_identity, test_support::write_executable};
use thalamus_harness_module::RunnerAssembly;

const SESSION: &str = "daemon-upgrade-session";
const MODULE_START: &str = "harness module starting";
const KEEPS_HOSTS: &str = "a restart keeps this module's hosts";
const STOPS_HOSTS: &str = "a restart stops this module's hosts";

fn upgrade_tools() -> (PathBuf, PathBuf) {
    if let (Some(daemon), Some(ck)) = (
        std::env::var_os("THALAMUS_SUBCONSCIOUS_UPGRADE_BIN"),
        std::env::var_os("THALAMUS_SUBCONSCIOUS_CK_BIN"),
    ) {
        return (PathBuf::from(daemon), PathBuf::from(ck));
    }
    let output = Command::new(env!("CARGO"))
        .current_dir(pinned_daemon::subconscious_root())
        // The daemon hashes the complete executable at startup. Leave out debug
        // symbols so that hash covers a smaller file.
        .env("CARGO_PROFILE_DEV_DEBUG", "0")
        .args([
            "build",
            "--quiet",
            "--locked",
            "-p",
            "subc-core",
            "--features",
            "test-support",
            "--bin",
            "ck-subc-under-test",
            "--bin",
            "ck",
            "--message-format=json-render-diagnostics",
        ])
        .stderr(Stdio::inherit())
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "building the pinned daemon and operator CLI failed"
    );
    let artifacts: Vec<Value> = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .filter_map(|line| serde_json::from_str(line).ok())
        .collect();
    let binary = |name| {
        artifacts
            .iter()
            .find_map(|artifact| {
                (artifact["reason"] == "compiler-artifact" && artifact["target"]["name"] == name)
                    .then(|| artifact["executable"].as_str().map(PathBuf::from))
                    .flatten()
            })
            .expect("cargo reported no executable for the requested binary")
    };
    (binary("ck-subc-under-test"), binary("ck"))
}

fn upgrade_logs(data: &Path) -> Vec<String> {
    [
        data.join("cortexkit/run/logs"),
        data.join("cortexkit").join(MODULE_ID).join("logs"),
    ]
    .into_iter()
    .filter_map(|dir| std::fs::read_dir(dir).ok())
    .flatten()
    .filter_map(Result::ok)
    .filter_map(|entry| std::fs::read_to_string(entry.path()).ok())
    .flat_map(|text| {
        text.lines()
            .filter(|line| {
                line.contains("upgrad")
                    || line.contains("resum")
                    || line.contains("control connection")
                    || line.contains(MODULE_START)
                    || line.contains(KEEPS_HOSTS)
                    || line.contains(STOPS_HOSTS)
                    || line.contains("stopping row=")
            })
            .map(str::to_owned)
            .collect::<Vec<_>>()
    })
    .collect()
}

// The real runner opens and reads this already-admitted, ended session in its own store.
// Seeding it before launch avoids starting a harness host or calling a model provider.
async fn seed_session(data: &Path, work: &Path) {
    use thalamus_harness_module::runner::{Binding, Runner};
    let path = data.join("cortexkit").join(MODULE_ID).join("store.db");
    scratch::create_private_dir_all(path.parent().unwrap()).unwrap();
    let ack = subc_protocol::ModuleHelloAckBody {
        negotiated_ver: subc_protocol::PROTOCOL_VERSION,
        subc_ops: vec![],
        subc_capabilities: vec![],
        machine_id: None,
        resume_token: None,
        storage: Some(
            serde_json::to_value(StorageDescriptor {
                module_id: MODULE_ID.into(),
                storage_namespace: "default".into(),
                isolation: Isolation::Module,
                backend: StorageBackend::Sqlite {
                    path: path.display().to_string(),
                },
            })
            .unwrap(),
        ),
    };
    let (store, ledger, _) = thalamus_harness_module::wire::open_ledger(&ack).unwrap();
    let water = ledger.lock().unwrap().high_water().unwrap();
    let runner = Runner::with_hosts(
        store.clone(),
        water.clone(),
        ledger,
        Default::default(),
        None,
    )
    .unwrap();
    let owner = subc_protocol::Principal::Reserved {
        module_id: "prefrontal-core".into(),
    };
    let binding = Binding {
        identity: BindIdentity::new("opencode2", SESSION),
        principal: Some(owner.clone()),
        stamp: None,
        role_versions: None,
        neutral_roles: false,
        spend_keys_exhausted: false,
        person_app: false,
    };
    let reference = binding.session_ref().unwrap();
    let record = json!({
        "harness":"opencode2", "project_root":work, "session":SESSION,
        "lineage":"upgrade-lineage", "lineage_no":0, "incarnation":"upgrade-incarnation",
        "owner":{"principal":owner}, "key":"upgrade-host",
        "launch":{"session_ref":reference,"project_root":work,"open_id":"f9be675c-d8b1-4c00-8b42-72a44e5feadc","no_tools":true},
        "baseline":cortexkit_role_llm_runner::baseline::Baseline::new(vec![], "upgrade-composition", vec![]),
        "admission_send_id":"earlier-admission", "last_activity": 1, "ended_reason":"host_gone",
    });
    store.with_conn_fenced(|db| {
        db.execute("INSERT INTO harness_runner_session(session_ref,record,updated_at) VALUES (?1,?2,1)", [&reference, &record.to_string()])?;
        db.execute("INSERT INTO harness_runner_lineage(session_ref,lineage,entry_count) VALUES (?1,'upgrade-lineage',1)", [&reference])?;
        db.execute("INSERT INTO harness_runner_window(session_ref,lineage,first_ordinal) VALUES (?1,'upgrade-lineage',1)", [&reference])?;
        Ok(())
    }).unwrap();
    runner
        .dispatch(&binding, br#"{"method":"session.baseline","params":{}}"#)
        .await
        .expect("the seeded session must be readable");
    water.close().unwrap();
}

async fn client(path: &Path) -> TcpStream {
    let connection = connection_file::read(path).unwrap();
    let endpoint = &connection.endpoints[0];
    let mut client = TcpStream::connect((endpoint.host.as_str(), endpoint.port))
        .await
        .unwrap();
    authenticate_client(&mut client, &connection, Duration::from_secs(2))
        .await
        .unwrap();
    client
}

async fn registered_pid(path: &Path) -> u32 {
    let snapshot = rpc(
        &mut client(path).await,
        0,
        0,
        1,
        json!({"op":"supervisor.spawn_snapshot"}),
    )
    .await;
    snapshot["live"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["module_id"] == MODULE_ID)
        .and_then(|row| row["pid"].as_u64())
        .and_then(|pid| u32::try_from(pid).ok())
        .expect("supervisor snapshot names the registered runner")
}

/// The last lines of every log the daemon and the module wrote under `data`, for a
/// failure that needs to show what the module was doing, and on Linux the state of every
/// process started from an executable under `root` (the daemon and the module): whether
/// each thread runs, sleeps, or waits on the disk (`State`), and the kernel function it
/// waits in (`wchan`). A thread waiting on the disk under memory pressure and one waiting
/// on a socket for an answer look the same in the logs; this tells them apart.
fn log_tails(root: &Path, data: &Path) -> String {
    let mut text = [
        data.join("cortexkit/run/logs"),
        data.join("cortexkit").join(MODULE_ID).join("logs"),
    ]
    .into_iter()
    .filter_map(|dir| std::fs::read_dir(dir).ok())
    .flatten()
    .filter_map(Result::ok)
    .filter_map(|entry| {
        let text = std::fs::read_to_string(entry.path()).ok()?;
        let lines: Vec<&str> = text.lines().collect();
        let tail = lines[lines.len().saturating_sub(80)..].join("\n");
        Some(format!("== {}\n{tail}", entry.path().display()))
    })
    .collect::<Vec<_>>()
    .join("\n");
    if cfg!(target_os = "linux") {
        text.push_str(&process_states(root));
    }
    text
}

/// Linux only: see [`log_tails`].
fn process_states(root: &Path) -> String {
    let read = |path: PathBuf| std::fs::read_to_string(path).unwrap_or_default();
    let mut out = format!(
        "\n== machine\nloadavg {}{}",
        read("/proc/loadavg".into()),
        read("/proc/meminfo".into())
            .lines()
            .filter(|line| line.starts_with("MemAvailable") || line.starts_with("SwapFree"))
            .collect::<Vec<_>>()
            .join("\n")
    );
    let Ok(procs) = std::fs::read_dir("/proc") else {
        return out;
    };
    for proc in procs.filter_map(Result::ok) {
        let dir = proc.path();
        let Ok(exe) = std::fs::read_link(dir.join("exe")) else {
            continue;
        };
        if !exe.starts_with(root) {
            continue;
        }
        out.push_str(&format!(
            "\n== process {} {}\n",
            proc.file_name().to_string_lossy(),
            exe.display()
        ));
        let Ok(tasks) = std::fs::read_dir(dir.join("task")) else {
            continue;
        };
        for task in tasks.filter_map(Result::ok) {
            let task = task.path();
            let state = read(task.join("status"))
                .lines()
                .find(|line| line.starts_with("State:"))
                .unwrap_or_default()
                .to_owned();
            out.push_str(&format!(
                "{} {} {} wchan={}\n",
                task.file_name().unwrap_or_default().to_string_lossy(),
                read(task.join("comm")).trim(),
                state,
                read(task.join("wchan")).trim()
            ));
        }
    }
    out
}

async fn baseline(path: &Path, evidence: &Path, root: &Path, data: &Path) -> Value {
    let core = wait_json(evidence, |body| {
        body["consumer_identity"]["launch_nonce"].is_string()
    })
    .await;
    let mut client = client(path).await;
    let mut corr = 1;
    let route = route_open(&mut client, &mut corr, json!({
        "op":"route.open", "target":RouteTarget::ManagementSurface { module_id: MODULE_ID.into() },
        "identity":BindIdentity::new("opencode2", SESSION), "consumer_identity":core["consumer_identity"],
    }), Instant::now()+Duration::from_secs(60)).await.unwrap_or_else(|error| panic!("{error}\n{}", log_tails(root, data)));
    let channel = route["route_channel"].as_u64().unwrap() as u16;
    let epoch = route["route_epoch"].as_u64().unwrap() as u32;
    let (ty, described) = rpc_frame(
        &mut client,
        channel,
        epoch,
        corr + 1,
        json!({"method":"role.describe","params":{}}),
    )
    .await;
    if ty != FrameType::Response {
        let health = rpc(
            &mut client,
            0,
            0,
            corr + 2,
            json!({"op":"supervisor.health_probe","module_id":MODULE_ID}),
        )
        .await;
        panic!(
            "runner did not serve role.describe: {}; health: {health}",
            String::from_utf8_lossy(&described)
        );
    }
    let described: Value = serde_json::from_slice(&described).unwrap();
    assert!(described["result"].is_object(), "{described}");
    let reply = rpc(
        &mut client,
        channel,
        epoch,
        corr + 2,
        json!({"method":"session.baseline","params":{}}),
    )
    .await;
    assert!(
        reply["result"]["baseline"].is_object(),
        "the recorded session is not readable: {reply}"
    );
    reply
}

#[tokio::test]
#[ignore = "requires the pinned Linux daemon with test-support and its ck operator CLI"]
async fn real_daemon_in_place_upgrade_resumes_runner_process_and_session() {
    in_place_upgrade(false).await;
}

#[tokio::test]
#[ignore = "requires Linux daemon 0.54.3 or newer with test-support and its ck operator CLI"]
async fn real_daemon_in_place_upgrade_resumes_runner_with_containment_carry() {
    in_place_upgrade(true).await;
}

async fn in_place_upgrade(carry_containment: bool) {
    // The daemon publishes a Unix rendezvous socket under this root. Keep the path
    // short enough for sockaddr_un even on builders with a long temporary directory.
    let scratch = tempfile::Builder::new().prefix("tu-").tempdir().unwrap();
    let root = scratch.path();
    let binary = ckdev_binary(env!("CARGO_BIN_EXE_ck-thalamus-harness"));
    let fixture = ckdev_binary(env!("CARGO_BIN_EXE_harness-native-fixture"));
    let work = root.join("work");
    let data = root.join("data");
    let config = root.join("config/cortexkit");
    let runtime = root.join("runtime");
    let home = root.join("home");
    for dir in [&config, &runtime, &data, &work, &home] {
        scratch::create_private_dir_all(dir).unwrap();
    }
    scratch::create_private_dir_all(&data.join("cortexkit/run")).unwrap();
    seed_session(&data, &work).await;
    let (daemon_source, ck_source) = upgrade_tools();
    let ck = ckdev_binary(&ck_source);
    let daemon_bin = root.join("ckdev-subc-upgrade-fixture");
    write_executable(&daemon_bin, std::fs::File::open(&daemon_source).unwrap()).unwrap();
    let approval = root.join("approve.txt");
    std::fs::write(&approval, "approve\n".repeat(16)).unwrap();
    let harness_config = root.join("harness-config.json");
    std::fs::write(&harness_config, br#"{"format":2}"#).unwrap();
    std::fs::write(
        config.join("thalamus-harness.jsonc"),
        json!({"carry_containment":carry_containment}).to_string(),
    )
    .unwrap();
    let vault_evidence = root.join("vault.json");
    let core_evidence = root.join("core.json");
    std::fs::write(config.join("subc.jsonc"), json!({
        "version":1, "storage":{"backend":"sqlite","data_home":data},
        "privileged_operator_prompt":"log",
        "modules": {
            MODULE_ID:{"program":binary,"reserved":true,"registration_channel":true,"args":[],
                "carry_containment":carry_containment,
                "env":{"THALAMUS_HARNESS_CONFIG":harness_config,"XDG_CONFIG_HOME":root.join("config"),"XDG_DATA_HOME":data,"HOME":home}},
            "claustrum":{"program":fixture,"reserved":true,"env":{"FIXTURE_EVIDENCE":vault_evidence,
                "FIXTURE_VAULT_STATE":root.join("vault-state.json")}},
            "prefrontal-core":{"program":fixture,"reserved":true,"env":{"FIXTURE_EVIDENCE":core_evidence,"FIXTURE_WORKDIR":work}}
        }
    }).to_string()).unwrap();
    let connection_path = runtime.join("subc-connection.json");
    let sandbox = |command: &mut Command| {
        command
            .env("XDG_CONFIG_HOME", root.join("config"))
            .env("XDG_DATA_HOME", &data)
            .env("XDG_RUNTIME_DIR", &runtime)
            .env("HOME", &home)
            .env("TMPDIR", &runtime)
            .env("SUBC_CONNECTION_FILE", &connection_path);
    };
    let mut command = Command::new(&daemon_bin);
    sandbox(&mut command);
    let port = std::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    command
        .process_group(0)
        .env("SUBC_PORT", port.to_string())
        .env("SUBC_CGROUP_PLACEMENT", "disabled")
        .env("SUBC_TEST_OPERATOR_SCRIPT", &approval)
        .env_remove("SUBC_TEST_UPGRADE_TEAM_ID")
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit());
    set_test_child_umask(&mut command);
    let daemon = Daemon {
        child: command.spawn().unwrap(),
    };
    wait_for_file(&connection_path).await;
    let live = connection_file::read_for_client_with_local_endpoint(&connection_path).unwrap();
    assert!(
        matches!(
            live.local_endpoint,
            Some(connection_file::LocalEndpoint::Unix { .. })
        ),
        "the pinned daemon did not publish a local Unix endpoint"
    );
    let initial = baseline(&connection_path, &core_evidence, root, &data).await;
    let pid = registered_pid(&connection_path).await;
    let before = read_identity(pid).unwrap().unwrap();

    // Discovery and module serving start while the daemon hashes its boot image.
    // The operator needs that identity before requesting the switch.
    let mut client = client(&connection_path).await;
    timeout(Duration::from_secs(20), async {
        for corr in 1.. {
            let described = rpc(&mut client, 0, 0, corr, json!({"op":"server.describe"})).await;
            if described["counters"]["daemon_identity"]["pid"] == daemon.child.id() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "the daemon did not publish its boot identity: {:?}",
            upgrade_logs(&data)
        )
    });
    drop(client);

    // Give the running daemon a new executable inode at the same path, as a deploy does.
    let placed = root.join("ckdev-subc-next");
    write_executable(&placed, std::fs::File::open(&daemon_source).unwrap()).unwrap();
    std::fs::rename(placed, &daemon_bin).unwrap();
    std::fs::remove_file(&core_evidence).unwrap();
    let cli = |args: &[&str]| {
        let mut command = Command::new(&ck);
        sandbox(&mut command);
        let output = command
            .arg("--subc")
            .arg(&connection_path)
            .arg("--json")
            .args(args)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "ck {args:?}: {}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        serde_json::from_slice::<Value>(&output.stdout).unwrap()
    };
    let upgraded = cli(&["daemon", "upgrade", "--in-place"]);
    assert_eq!(
        upgraded["outcome"],
        "upgraded",
        "{upgraded}; {:?}",
        upgrade_logs(&data)
    );
    let described = cli(&["daemon"]);
    let report = &described["counters"]["last_upgrade"];
    assert_eq!(report["attempt_id"], upgraded["attempt_id"], "{report}");
    assert!(
        report["modules"].as_array().is_some_and(|modules| modules
            .iter()
            .any(|entry| { entry["id"] == MODULE_ID && entry["disposition"] == "resumed" })),
        "daemon did not report a token resume for the runner: {upgraded}; {report}; {:?}",
        upgrade_logs(&data)
    );
    assert_eq!(
        connection_file::read(&connection_path).unwrap().pid,
        daemon.child.id()
    );
    assert_eq!(registered_pid(&connection_path).await, pid);
    assert_eq!(read_identity(pid).unwrap(), Some(before));
    assert_eq!(
        baseline(&connection_path, &core_evidence, root, &data).await,
        initial
    );

    let logs = upgrade_logs(&data);
    let carry_message = if carry_containment {
        KEEPS_HOSTS
    } else {
        STOPS_HOSTS
    };
    assert!(
        logs.iter().any(|line| line.contains(carry_message)),
        "module did not load carry_containment={carry_containment}: {logs:#?}"
    );
    assert_eq!(
        logs.iter()
            .filter(|line| line.contains(MODULE_START))
            .count(),
        1,
        "expected exactly one module start: {logs:#?}"
    );
    assert!(
        !logs.iter().any(|line| line.contains("stopping row=")),
        "module took a stop path during the upgrade: {logs:#?}"
    );
}
