//! Count the real startup computation and observe its consumers without a real host.
use super::*;
use cortexkit_store_types::{Isolation, StorageBackend, StorageDescriptor};
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, OnceLock, Weak};
use subc_transport::connection_file::{ConnectionInfo, Endpoint};
use tokio::net::TcpListener;

#[derive(Default)]
struct Probe {
    computations: AtomicUsize,
    consumers: Mutex<Vec<(&'static str, Arc<crate::holder_launch::compat::Compat>)>>,
    changed: tokio::sync::Notify,
}

fn probes() -> &'static Mutex<BTreeMap<PathBuf, Weak<Probe>>> {
    static PROBES: OnceLock<Mutex<BTreeMap<PathBuf, Weak<Probe>>>> = OnceLock::new();
    PROBES.get_or_init(Default::default)
}

fn probe(root: &Path) -> Option<Arc<Probe>> {
    probes().lock().unwrap().get(root).and_then(Weak::upgrade)
}

struct Registered {
    root: PathBuf,
    probe: Arc<Probe>,
}

impl Registered {
    fn new(root: &Path) -> Self {
        // The module looks its probe up by the data folder it resolved at start, which on
        // Windows is spelled differently from the one the test names.
        let root = crate::private_fs::resolve_root(root).unwrap();
        let probe = Arc::new(Probe::default());
        assert!(probes()
            .lock()
            .unwrap()
            .insert(root.clone(), Arc::downgrade(&probe))
            .is_none());
        Self { root, probe }
    }
}

impl Drop for Registered {
    fn drop(&mut self) {
        probes().lock().unwrap().remove(&self.root);
    }
}

pub(super) fn computed(root: &Path) -> Option<crate::holder_launch::compat::Compat> {
    let probe = probe(root)?;
    let count = probe.computations.fetch_add(1, Ordering::SeqCst) + 1;
    // Different results expose a second computation even when no native binary is staged.
    let mut compat = crate::holder_launch::compat::Compat::this_build();
    compat.digests.insert(
        "snapshot-host".into(),
        crate::holder_launch::compat::Digests {
            algorithm: crate::holder_launch::digest::ALGORITHM.into(),
            launch: format!("sha256:{count:064x}"),
            plugin: "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                .into(),
        }
        .into(),
    );
    Some(compat)
}

pub(super) fn received(
    root: &Path,
    consumer: &'static str,
    compat: &Arc<crate::holder_launch::compat::Compat>,
) {
    if let Some(probe) = probe(root) {
        probe
            .consumers
            .lock()
            .unwrap()
            .push((consumer, compat.clone()));
        probe.changed.notify_one();
    }
}

async fn one_start(
    root: &Path,
    probe: &Probe,
) -> Vec<(&'static str, Arc<crate::holder_launch::compat::Compat>)> {
    // An ambient operator config must not redirect this test outside its private root.
    assert!(std::env::var_os("THALAMUS_HARNESS_CONFIG").is_none());
    let legacy = [
        root.join("holders/stale.secret"),
        root.join("vault-relay/token"),
        root.join("pi-heads.json"),
    ];
    for path in &legacy {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, thalamus_holder::secret::random_hex(32)).unwrap();
    }
    let (listener, mut task, control, key, daemon_id, version) = start_control(root).await;
    let mut sdk = tokio::task::JoinSet::new();
    let vault = crate::module_secrets::test_daemon::State::default();
    // GitHub's Windows computers on Arm and its Intel Macs can stand still for over ten
    // seconds, so every wait for something that has to come has a minute.
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let changed = probe.changed.notified();
            if probe.consumers.lock().unwrap().iter().any(|(name, _)| *name == "pi") {
                break;
            }
            tokio::select! {
                ended = &mut task => panic!("module startup ended before its compatibility consumers: {ended:?}"),
                _ = changed => {}
                accepted = listener.accept() => {
                    sdk.spawn(crate::module_secrets::test_daemon::serve(accepted.unwrap().0,
                        key.clone(), daemon_id, version.into(), vault.clone()));
                }
            }
        }
    }).await.expect("the module did not reach all three compatibility consumers");
    for path in legacy {
        assert!(
            !path.exists(),
            "startup left a legacy secret file: {}",
            path.display()
        );
    }
    assert!(
        vault.lock().unwrap().metadata()["items"]
            .as_array()
            .unwrap()
            .is_empty(),
        "startup copied a legacy file into the vault"
    );
    drop(control);
    drop(listener);
    tokio::time::timeout(Duration::from_secs(60), task)
        .await
        .expect("the module did not finish after control EOF")
        .unwrap()
        .unwrap();
    std::mem::take(&mut *probe.consumers.lock().unwrap())
}

async fn start_control(
    root: &Path,
) -> (
    TcpListener,
    tokio::task::JoinHandle<Result<(), Error>>,
    TcpStream,
    Vec<u8>,
    [u8; 16],
    &'static str,
) {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let connection_path = root.join("connection.json");
    let key = vec![7; 32];
    let daemon_id = [9; 16];
    // SDK consumers require a supported daemon version before they open routes.
    let version = "0.49.3";
    subc_transport::connection_file::write_atomic(
        &connection_path,
        &ConnectionInfo {
            schema: 1,
            wire_version: Some(2),
            endpoints: vec![Endpoint {
                host: "127.0.0.1".into(),
                port: listener.local_addr().unwrap().port(),
            }],
            key: key.clone(),
            daemon_id,
            pid: std::process::id(),
            daemon_ver: version.into(),
        },
    )
    .unwrap();
    // Each simulated instance is unregistered and uses this fixture's TCP daemon.
    let task = tokio::spawn(run_inner(
        connection_path,
        root.join("user.jsonc"),
        |_, _| {},
        None,
        tokio::time::Instant::now(),
    ));
    let (mut control, _) = tokio::time::timeout(Duration::from_secs(60), listener.accept())
        .await
        .unwrap()
        .unwrap();
    subc_transport::authenticate_server(
        &mut control,
        &key,
        &daemon_id,
        version,
        Duration::from_secs(60),
    )
    .await
    .unwrap();
    let hello = read_frame(&mut control).await.unwrap().unwrap();
    assert_eq!(hello.header.ty, FrameType::Hello);
    let ack = ModuleHelloAckBody {
        resume_token: None,
        negotiated_ver: 2,
        subc_ops: vec![],
        subc_capabilities: vec![],
        machine_id: None,
        storage: Some(
            serde_json::to_value(StorageDescriptor {
                module_id: crate::MODULE_ID.into(),
                storage_namespace: crate::MODULE_ID.into(),
                isolation: Isolation::Module,
                backend: StorageBackend::Sqlite {
                    path: root.join("store.db").display().to_string(),
                },
            })
            .unwrap(),
        ),
    };
    write_frame(
        &mut control,
        &Frame::build(
            FrameType::HelloAck,
            flags(),
            0,
            0,
            hello.header.corr,
            serde_json::to_vec(&ack).unwrap(),
        )
        .unwrap(),
    )
    .await
    .unwrap();
    (listener, task, control, key, daemon_id, version)
}

fn format_two_fixture() -> tempfile::TempDir {
    let root = crate::tests::module_data_dir();
    std::fs::write(root.path().join("config.json"), br#"{"format":2,"pi":{}}"#).unwrap();
    // These two need no section. A running host keeps the runner alive until the module
    // exits, which these starts, cut short in this process, never do.
    std::fs::write(
        root.path().join("user.jsonc"),
        br#"{"claude_code":{"enabled":false},"antigravity":{"enabled":false}}"#,
    )
    .unwrap();
    root
}

/// The saved tool outputs of every module lie side by side, and other programs look for them
/// under the name that the daemon knows. So the folder above this module's own is taken from
/// the daemon's path, also when this module's folder is a link to another disk.
#[cfg(unix)]
#[test]
fn the_cortexkit_data_folder_holds_the_modules_folder_and_not_what_it_links_to() {
    let temp = crate::tests::module_data_dir();
    let elsewhere = temp.path().join("elsewhere/module");
    std::fs::create_dir_all(&elsewhere).unwrap();
    let data = temp.path().join("cortexkit");
    std::fs::create_dir(&data).unwrap();
    std::os::unix::fs::symlink(&elsewhere, data.join("module")).unwrap();
    let ack = crate::tests::ack(&data.join("module/store.db"));
    let storage = super::ModuleStorage::from_ack(&ack).unwrap();
    assert_ne!(storage.root.parent(), Some(data.as_path()));
    assert_eq!(storage.data_folder(), Some(data));
}

/// Models and other programs read the path in a note, and few understand the `\\?\` that
/// Windows puts in front of a canonical path.
#[cfg(windows)]
#[test]
fn the_cortexkit_data_folder_has_its_ordinary_windows_spelling() {
    let temp = crate::tests::module_data_dir();
    let data = temp.path().canonicalize().unwrap();
    assert!(data.to_str().unwrap().starts_with(r"\\?\"));
    let ordinary = data.to_str().unwrap().strip_prefix(r"\\?\").unwrap();
    for path in [
        format!(r"{}\module\store.db", data.display()),
        format!("{ordinary}/module/store.db"),
    ] {
        let ack = crate::tests::ack(std::path::Path::new(&path));
        let storage = super::ModuleStorage::from_ack(&ack).unwrap();
        let folder = storage.data_folder().unwrap();
        assert_eq!(folder.to_str(), Some(ordinary));
    }
}

#[cfg(unix)]
#[test]
fn the_resolved_module_data_root_allows_private_moves_but_not_inner_links() {
    use crate::runner::harness_move::{files, spool::Spool};
    use std::{fs, os::unix::fs::symlink};

    let temp = crate::tests::module_data_dir();
    let volume = temp.path().join("volume");
    let alias = temp.path().join("alias");
    fs::create_dir(&volume).unwrap();
    symlink(&volume, &alias).unwrap();
    let expected = volume.join("module");
    let ack = crate::tests::ack(&alias.join("module/store.db"));
    let storage = super::ModuleStorage::from_ack(&ack).unwrap();
    assert!(
        !expected.exists(),
        "resolving a new root must not create it"
    );
    fs::create_dir(&expected).unwrap();
    let (_store, _ledger, root) = super::open_ledger_reporting(storage, |_| {}).unwrap();

    let staging = root.join("harness-moves");
    files::write(&staging.join("move-list.json"), &"move list").unwrap();
    assert!(expected.join("harness-moves/move-list.json").is_file());
    let deadline = std::time::Instant::now() + crate::runner::harness_move::STAGING_BUDGET;
    let spool = Spool::create(&staging.join("move-spool.sqlite"), deadline).unwrap();
    assert_eq!(spool.message_count().unwrap(), 0);

    let outside = temp.path().join("outside");
    fs::create_dir(&outside).unwrap();
    let redirect = staging.join("redirect");
    symlink(&outside, &redirect).unwrap();
    let refusal = files::write(&redirect.join("move-list.json"), &"move list").unwrap_err();
    assert!(refusal.message.contains("is not a directory"));
    assert!(Spool::create(&redirect.join("move-spool.sqlite"), deadline).is_err());
    assert_eq!(fs::read_dir(outside).unwrap().count(), 0);
}

#[test]
fn a_module_start_computes_compatibility_once_and_each_later_start_computes_again() {
    let root = format_two_fixture();
    let registered = Registered::new(root.path());
    // A process restart drops its runtime, including process-lifetime background tasks.
    // Keeping one runtime across both starts would not model that process boundary.
    let start = || {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap()
            .block_on(one_start(root.path(), &registered.probe))
    };
    let first = start();
    assert_eq!(
        registered.probe.computations.load(Ordering::SeqCst),
        1,
        "one module start recomputed its compatibility snapshot"
    );
    crate::tests::await_lease(&root.path().join("store.db"), Duration::from_secs(60));
    let second = start();
    assert_eq!(
        registered.probe.computations.load(Ordering::SeqCst),
        2,
        "a later module start must compute a fresh snapshot"
    );
    assert!(!Arc::ptr_eq(&first[0].1, &second[0].1));
    assert_ne!(first[0].1.digests, second[0].1.digests);
}

/// A build that saved no layouts recorded this chat. Its program goes after the first start
/// of this build, whether or not that start has a host for it.
#[test]
fn a_module_start_saves_what_recorded_antigravity_chats_are_read_with() {
    use crate::antigravity::layouts::tests::{chat, image};
    use sha2::{Digest, Sha256};

    let root = format_two_fixture();
    let registered = Registered::new(root.path());
    let start = || {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap()
            .block_on(one_start(root.path(), &registered.probe));
        crate::tests::await_lease(&root.path().join("store.db"), Duration::from_secs(60));
    };
    start();
    let program = root.path().join("agy");
    let bytes = image("");
    std::fs::write(&program, &bytes).unwrap();
    let sha256 = format!("{:x}", Sha256::digest(&bytes));
    let file = chat(root.path());
    let locator = crate::runner::store::harness_content::ContentLocator::Antigravity {
        file: file.clone(),
        session: "native".into(),
        executable: program.clone(),
        version: "1.7.0".into(),
        sha256: sha256.clone(),
    };
    rusqlite::Connection::open(root.path().join("store.db"))
        .unwrap()
        .execute(
            "INSERT INTO harness_runner_content_source(session_ref,harness,locator)
             VALUES ('chat','antigravity',?1)",
            [serde_json::to_string(&locator).unwrap()],
        )
        .unwrap();
    start();
    let saved = root
        .path()
        .join(format!("antigravity/step-layouts/{sha256}.json"));
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    while !saved.is_file() {
        assert!(std::time::Instant::now() < deadline, "no layout was saved");
        std::thread::sleep(Duration::from_millis(20));
    }
    std::fs::remove_file(&program).unwrap();
    crate::antigravity::layouts::tests::assert_reads_as_after_a_restart(
        &file, &program, "1.7.0", &sha256,
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn preflight_runner_and_pi_receive_the_same_compatibility_snapshot() {
    let root = format_two_fixture();
    let registered = Registered::new(root.path());
    let consumers = one_start(root.path(), &registered.probe).await;
    assert_eq!(
        consumers.iter().map(|(name, _)| *name).collect::<Vec<_>>(),
        ["preflight", "runner", "pi"]
    );
    for (name, compat) in &consumers {
        assert!(
            Arc::ptr_eq(&consumers[0].1, compat),
            "{name} did not receive the preflight's shared snapshot"
        );
        assert_eq!(
            compat.digests["snapshot-host"].launch.as_deref(),
            Ok("sha256:0000000000000000000000000000000000000000000000000000000000000001")
        );
        assert_eq!(compat.digests, consumers[0].1.digests);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn module_starts_after_rollback_and_saves_the_new_legacy_deployment() {
    use crate::config::converter::{convert, BACKUP_NAME};
    use std::fs;

    let data = crate::tests::module_data_dir();
    let root = data.path();
    let deployment = root.join("config.json");
    let user = root.join("user.jsonc");
    let backup = root.join(BACKUP_NAME);
    fs::write(&deployment, br#"{"carry_containment":false,"pi":{}}"#).unwrap();
    convert(root, &deployment, &user).unwrap();
    let previous_backup = fs::read(&backup).unwrap();
    let previous_user = fs::read(&user).unwrap();

    fs::copy(&backup, &deployment).unwrap();
    let mut restored: serde_json::Value = serde_json::from_slice(&previous_backup).unwrap();
    let hosted = serde_json::json!({"pi": crate::tests::absolute_path("/card/cli.js"), "node": crate::tests::absolute_path("/card/node")});
    restored["pi"]["hosted_heads"] = hosted.clone();
    restored["carry_containment"] = serde_json::json!(true);
    let restored_bytes = serde_json::to_vec(&restored).unwrap();
    fs::write(&deployment, &restored_bytes).unwrap();

    let registered = Registered::new(root);
    let consumers = one_start(root, &registered.probe).await;
    assert!(consumers.iter().any(|(name, _)| *name == "runner"));
    assert_eq!(fs::read(&backup).unwrap(), restored_bytes);
    assert_eq!(fs::read(&user).unwrap(), previous_user);
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&fs::read(&deployment).unwrap()).unwrap(),
        serde_json::json!({"format": 2, "pi": {"hosted_heads": hosted}})
    );
}

#[tokio::test]
async fn invalid_settings_refuse_runner_requests_after_hello_without_touching_state() {
    for (card, user, file, at) in [
        (r#"{"format":2,"pi":{}}"#, "{", "user.jsonc", "\"\""),
        (
            r#"{"format":2,"pi":{}}"#,
            r#"{"pi":{"env":{"BASH_ENV":"sentinel"}}}"#,
            "user.jsonc",
            "/pi/env/BASH_ENV",
        ),
        (
            r#"{"format":2,"pi":{},"unknown":"sentinel"}"#,
            "{}",
            "config.json",
            "/unknown",
        ),
        (
            r#"{"pi":{},"opencode2":{"hosts":{"env":{"CARD_DIR":"sentinel-env"},"auth":{"provider":"sentinel-auth"}}}}"#,
            "{}",
            "config.json",
            "/opencode2/hosts/auth",
        ),
    ] {
        let data = tempfile::tempdir().unwrap();
        let root = data.path();
        std::fs::write(root.join("config.json"), card).unwrap();
        std::fs::write(root.join("user.jsonc"), user).unwrap();
        let legacy = root.join("pi-heads.json");
        std::fs::write(&legacy, "keep me").unwrap();
        let (_listener, task, mut control, _, _, _) = start_control(root).await;
        let request = |corr, body: serde_json::Value| {
            Frame::build(
                FrameType::Request,
                flags(),
                1,
                0,
                corr,
                serde_json::to_vec(&body).unwrap(),
            )
            .unwrap()
        };
        // The health check answers from the first moment on, also before the settings are read.
        let body = tokio::time::timeout(Duration::from_secs(60), async {
            loop {
                let body = health(&mut control).await;
                if body["metrics"]["components"]["settings"]["ready"] == false {
                    break body;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(body["status"], "degraded", "{body}");
        let summary = body["summary"].as_str().unwrap().to_owned();
        assert!(
            summary.starts_with("Third-Party Harnesses can't use its settings: ")
                && summary.contains(file)
                && summary.contains(at.trim_matches('"')),
            "{summary}"
        );
        let settings = &body["metrics"]["components"]["settings"];
        assert_eq!(settings["ready"], false, "{body}");
        let reason = settings["reason"].as_str().unwrap();
        assert!(reason.contains(file) && reason.contains(at), "{reason}");
        assert_eq!(body["detail"], reason);
        assert!(!body.to_string().contains("sentinel"));
        write_frame(
            &mut control,
            &request(2, serde_json::json!({"method":"session.send","params":{}})),
        )
        .await
        .unwrap();
        let refused = tokio::time::timeout(Duration::from_secs(60), read_frame(&mut control))
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(refused.header.ty, FrameType::Error);
        let refused: serde_json::Value = serde_json::from_slice(&refused.body).unwrap();
        assert_eq!(refused["code"], "transient");
        assert_eq!(refused["message"], summary);
        drop(control);
        tokio::time::timeout(Duration::from_secs(60), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(
            std::fs::read_to_string(root.join("config.json")).unwrap(),
            card
        );
        assert_eq!(
            std::fs::read_to_string(root.join("user.jsonc")).unwrap(),
            user
        );
        assert_eq!(std::fs::read_to_string(legacy).unwrap(), "keep me");
        assert!(!root.join("store.db").exists());
        assert!(!root.join(crate::config::converter::BACKUP_NAME).exists());
        assert!(!root.join("host-supervisor").exists());
    }
}

#[tokio::test]
async fn claude_code_startup_brings_up_the_tool_server_and_gateway() {
    let fixture = crate::runner::stand_in::fixture();
    let root = fixture._dir.path();
    let host = crate::claude_code::host::ClaudeCodeHost::new(
        fixture.ledger.clone(),
        crate::claude_code::Config {
            executable: root.join("claude"),
            version: crate::claude_code::process::PINNED_VERSION.into(),
            plugin: None,
            fork_tools: false,
        },
        root,
    );
    let started = start_claude_code(
        &fixture.runner,
        &fixture.ledger,
        host.clone(),
        Arc::new(cortexkit_claustrum_client::UnavailableCredentialResolver),
        &crate::harness_programs::Programs::stand_in(root),
        true,
    )
    .await
    .expect("a configured Claude Code host can start its loopback servers");
    assert!(Arc::ptr_eq(&started.host, &host));
    assert!(started._tools.url.starts_with("http://127.0.0.1:"));
    assert!(started._gateway.base_url().starts_with("http://127.0.0.1:"));
}

#[cfg(windows)]
#[tokio::test]
async fn windows_pi_starts_its_hosted_supervisor_without_a_listed_head() {
    let fixture = crate::runner::stand_in::fixture();
    let root = fixture._dir.path();
    let host = Arc::new(crate::pi_head::PiHeadHost::new(fixture.ledger.clone()).unwrap());
    let config = crate::config::PiConfig {
        hosted_heads: Some(crate::config::HostedHeadsConfig {
            found: None,
            extension_choice: Default::default(),
            pi: root.join("cli.js"),
            node: root.join("node"),
            loader: None,
            env: Default::default(),
            cache_policy: Vec::new(),
            plugins: None,
        }),
        ..Default::default()
    };
    let health = Arc::new(Health::default());
    let pi = start_pi(
        &fixture.runner,
        host,
        config,
        root,
        &health,
        &root.join("daemon.json"),
        None,
        None,
        1,
        Arc::new(crate::holder_launch::compat::Compat::this_build()),
        crate::module_secrets::Secrets::stand_in(),
        &crate::harness_programs::Programs::stand_in(root),
    )
    .await
    .unwrap();
    assert_eq!(health.host_error("pi"), None);
    pi.hosted.shutdown().await;
    assert!(!root.join("holders").exists());
}

/// Send one request on `channel` and return its answer, passing over other frames.
async fn ask(control: &mut TcpStream, channel: u16, body: serde_json::Value) -> serde_json::Value {
    let corr = 900 + u64::from(channel);
    let body = serde_json::to_vec(&body).unwrap();
    let request = Frame::build(FrameType::Request, flags(), channel, 0, corr, body).unwrap();
    write_frame(control, &request).await.unwrap();
    loop {
        let frame = read_frame(control).await.unwrap().unwrap();
        if frame.header.corr == corr {
            return serde_json::from_slice(&frame.body).unwrap();
        }
    }
}

pub(super) async fn health(control: &mut TcpStream) -> serde_json::Value {
    ask(control, 0, serde_json::json!({"op":"health.check"})).await
}

/// Wait until a message is refused at once with a text that has `words`, and return the
/// refusal. A message sent before the start is held gets its answer once it is.
pub(super) async fn refusal(control: &mut TcpStream, words: &str) -> serde_json::Value {
    let send = serde_json::json!({"method":"session.send","params":{}});
    let refused = async {
        loop {
            let answer = ask(control, 1, send.clone()).await;
            if answer["message"]
                .as_str()
                .is_some_and(|message| message.contains(words))
            {
                return answer;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(60), refused)
        .await
        .unwrap_or_else(|_| panic!("no refusal names {words:?}"))
}

/// Wait until the module serves its runner.
pub(super) async fn serves(control: &mut TcpStream, within: Duration) {
    let deadline = tokio::time::Instant::now() + within;
    loop {
        let report = health(control).await;
        if report["metrics"]["components"]["agent_streams"]["ready"] == true {
            assert_eq!(report["metrics"]["components"]["settings"]["ready"], true);
            assert_eq!(report["metrics"]["components"]["preflight"]["ready"], true);
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the module didn't start by itself: {report}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Answer the module's requests to the vault from now on.
pub(super) fn vault(
    listener: TcpListener,
    key: Vec<u8>,
    daemon_id: [u8; 16],
    version: &'static str,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let state = crate::module_secrets::test_daemon::State::default();
        let mut sdk = tokio::task::JoinSet::new();
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            sdk.spawn(crate::module_secrets::test_daemon::serve(
                stream,
                key.clone(),
                daemon_id,
                version.into(),
                state.clone(),
            ));
        }
    })
}

const NO_HOSTS: &str = r#"{"pi":{"enabled":false},"opencode2":{"enabled":false},"claude_code":{"enabled":false},"antigravity":{"enabled":false}}"#;

/// The person corrects the file, and the module starts within seconds, without a restart.
/// Until then, and while the vault is away afterwards, a message is told why.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_start_goes_on_by_itself_once_the_settings_are_corrected_and_the_vault_answers() {
    let data = crate::tests::module_data_dir();
    let root = data.path();
    std::fs::write(root.join("config.json"), r#"{"format":2,"unknown":1}"#).unwrap();
    std::fs::write(root.join("user.jsonc"), r#"{"pi":{"enabled":"no"}}"#).unwrap();
    let (listener, task, mut control, key, daemon_id, version) = start_control(root).await;
    refusal(&mut control, "/unknown in config.json").await;
    std::fs::write(root.join("config.json"), r#"{"format":2}"#).unwrap();
    refusal(&mut control, "/pi/enabled in user.jsonc").await;
    std::fs::write(root.join("user.jsonc"), NO_HOSTS).unwrap();
    let waiting = crate::wire::start_hold::WAITING_FOR_VAULT;
    let refused = refusal(&mut control, waiting).await;
    assert_eq!(refused["code"], "transient");
    assert_eq!(refused["message"], waiting);
    assert_eq!(health(&mut control).await["summary"], waiting);
    assert!(!root.join("store.db").exists());
    let vault = vault(listener, key, daemon_id, version);
    serves(&mut control, Duration::from_secs(60)).await;
    // The programs' rows name the switches of the settings this start took.
    let bind = serde_json::json!({
        "op":"route.bind", "route_channel":2, "epoch":0, "principal":subc_protocol::Principal::Direct,
        "identity":{"harness":"claude-code", "session":""},
        "target":{"kind":"management_surface", "module_id":crate::MODULE_ID},
    });
    ask(&mut control, 0, bind).await;
    let status = serde_json::json!({"method":"harness.status", "params":{}});
    let status = ask(&mut control, 2, status).await;
    let rows = status["result"]["harnesses"].as_array().unwrap();
    assert_eq!(rows.len(), 4, "{status}");
    assert!(
        rows.iter().all(|row| row["switched_off"] == true),
        "{status}"
    );
    drop(control);
    task.await.unwrap().unwrap();
    vault.abort();
}

/// An error after the store has opened keeps the process up, too, and the next attempt, on
/// the same store, starts the runner. A second start that ends while it is held ends
/// without an error of its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_runner_that_did_not_open_is_opened_again_on_the_same_store() {
    let data = crate::tests::module_data_dir();
    let root = data.path();
    std::fs::write(root.join("config.json"), r#"{"format":2}"#).unwrap();
    std::fs::write(root.join("user.jsonc"), NO_HOSTS).unwrap();
    // The runner keeps a folder of this name.
    std::fs::write(root.join("opencode-sessions"), "in the way").unwrap();
    let start = async || {
        let (listener, task, mut control, key, daemon_id, version) = start_control(root).await;
        let vault = vault(listener, key, daemon_id, version);
        let refused = refusal(&mut control, "can't start: the folder ").await;
        assert_eq!(refused["code"], "transient");
        let report = health(&mut control).await;
        assert_eq!(report["summary"], refused["message"]);
        assert!(
            report["detail"]
                .as_str()
                .unwrap()
                .contains("opencode-sessions"),
            "{report}"
        );
        (task, control, vault)
    };
    let (task, control, vault) = start().await;
    drop(control);
    tokio::time::timeout(Duration::from_secs(60), task)
        .await
        .expect("a held start outlived its connection")
        .unwrap()
        .unwrap();
    vault.abort();
    crate::tests::await_lease(&root.join("store.db"), Duration::from_secs(60));

    let (task, mut control, vault) = start().await;
    std::fs::remove_file(root.join("opencode-sessions")).unwrap();
    serves(
        &mut control,
        thalamus_holder::reask_every() + Duration::from_secs(20),
    )
    .await;
    drop(control);
    task.await.unwrap().unwrap();
    vault.abort();
}
