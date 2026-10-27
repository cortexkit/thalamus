//! The live compaction probe's private stack: a private NATS bus and ck-bus
//! (`cortexkit-bus-testkit`), a private daemon, Magic Context's test build, the
//! harness module under test with real OpenCode 1.18.35, and the scope owner that
//! authenticates the session's management route. Everything lives under one private
//! run folder with its own HOME and XDG homes; nothing reads the operator's daemon,
//! bus, OpenCode server (port 9999), configuration or data.
//!
//! Every supervised program is staged through `ckdev_binary`. The daemon runs in its
//! own process group. Teardown asks the daemon to close its modules and each
//! runner to stop its owned hosts; `Drop` requests this path after failed assertions.
use super::crash::private_dir;
#[path = "daemon_shutdown.rs"]
mod daemon_shutdown;
use cortexkit_bus_testkit::{trust, BusOptions, BusServer, Module};
use cortexkit_test_support::ckdev_binary;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    os::unix::process::CommandExt,
    path::{Path, PathBuf},
    process::{Child, Command},
    sync::{Arc, Mutex},
    time::Duration,
};

/// Source revision and schema fences replace the staged Mach-O checksum: a Linux
/// build of the same source has different bytes. The fixture is still checked by
/// checksum and only ever copied, never opened in place.
pub const MC_REVISION: &str = "078697b20a13171633660c788fd5b7be20404f8c";
pub const MC_VERSION: &str = "ck-mc 0.49.23";
pub const MC_FENCES: &str = "context.db=103 store.db=74";
pub const MC_FIXTURE_SHA256: &str =
    "81db0c89e2d689e1a8db68e71ed701293a323d3778b2d6d3e078378f672d860f";
/// The daemon and ck-bus use the same source pin as the other Linux daemon probes.
pub const SUBC_REVISION: &str = "5353a1589878dcb77c226bd037b11d954dc0bdb1";
pub const OWNER: &str = "conformance-owner";
/// The fake provider's second model, which Magic Context's historian is configured to
/// use. It is served by the same loopback model; its own name lets the evidence tell
/// historian requests from the probe's turns.
pub const HISTORIAN_MODEL: &str = "historian";
/// The historian model's context window. Magic Context sends its whole historian system
/// prompt (about 63 KB) with every firing, far more than the probe's conversation window,
/// so the historian model gets a window of its own, as a real historian model would.
pub const HISTORIAN_WINDOW: u64 = 200_000;
/// Magic Context fires its historian once context usage reaches this percentage minus
/// two points (its default is 65); low, so the probe's short session folds.
pub const EXECUTE_THRESHOLD_PERCENTAGE: u64 = 20;
pub const SCOPE_REF: &str = "conformance";
/// Where ck-mc opens its own store under the rig's data home, relative to the run root.
pub const MC_STORE_PATH: &str = "data/cortexkit/magic-context/store.db";

pub fn sha256_file(path: &Path) -> String {
    format!("{:x}", Sha256::digest(std::fs::read(path).unwrap()))
}

fn required(name: &str) -> PathBuf {
    PathBuf::from(
        std::env::var_os(name).unwrap_or_else(|| panic!("set {name}; see this probe's README")),
    )
}

/// The programs and fixture one run uses, each checked.
#[derive(Clone, Debug)]
pub struct Inputs {
    pub daemon: PathBuf,
    pub ck_bus: PathBuf,
    pub mc: PathBuf,
    pub fixture: PathBuf,
    pub opencode: PathBuf,
    pub harness: PathBuf,
    pub owner: PathBuf,
    pub plugin: PathBuf,
}

impl Inputs {
    pub fn from_env(opencode: PathBuf) -> Self {
        let mc = required("CK_MC_BIN");
        let fixture = required("CK_MC_CONTEXT_FIXTURE");
        for (flag, expected) in [
            ("--version", format!("{MC_VERSION} ({MC_REVISION})")),
            ("--print-fences", MC_FENCES.to_owned()),
        ] {
            let output = Command::new(&mc).arg(flag).output().unwrap();
            assert!(output.status.success(), "Magic Context {flag} failed");
            assert_eq!(
                String::from_utf8(output.stdout).unwrap().trim(),
                expected,
                "unexpected Magic Context {flag}"
            );
        }
        assert_eq!(
            sha256_file(&fixture),
            MC_FIXTURE_SHA256,
            "unexpected Magic Context store fixture"
        );
        let version_home = tempfile::tempdir().unwrap();
        let version = Command::new(&opencode)
            .env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap())
            .env("HOME", version_home.path())
            .arg("--version")
            .output()
            .unwrap();
        assert_eq!(
            String::from_utf8(version.stdout).unwrap().trim(),
            "1.18.35",
            "the probe runs OpenCode 1.18.35 only"
        );
        let repo = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../..")
            .canonicalize()
            .unwrap();
        let daemon = required("CK_SUBC_BIN");
        // The daemon's build directory lives inside its pinned private checkout.
        let checkout = daemon
            .ancestors()
            .find(|dir| dir.join(".git").exists())
            .expect("CK_SUBC_BIN must be a build inside a subconscious checkout");
        let revision = Command::new("git")
            .arg("-C")
            .arg(checkout)
            .args(["rev-parse", "HEAD"])
            .output()
            .unwrap();
        assert_eq!(
            String::from_utf8_lossy(&revision.stdout).trim(),
            SUBC_REVISION,
            "the daemon is not the pinned subconscious build"
        );
        Self {
            daemon,
            ck_bus: required("CK_BUS_BIN"),
            mc,
            fixture,
            opencode,
            harness: PathBuf::from(env!("CARGO_BIN_EXE_ck-thalamus-harness")),
            owner: PathBuf::from(env!("CARGO_BIN_EXE_conformance-provider")),
            plugin: repo.join("opencode-plugin/thalamus/index.mjs"),
        }
    }
}

/// One bus message the observer saw.
#[derive(Clone, Debug)]
pub struct BusEvent {
    pub subject: String,
    pub headers: BTreeMap<String, String>,
    pub payload: Vec<u8>,
}

pub struct Rig {
    pub root: PathBuf,
    pub bus: BusServer,
    pub bus_identity: thalamus_harness_module::process_identity::ProcessIdentity,
    daemon: Mutex<Option<Child>>,
    signer: Mutex<Option<tokio::task::JoinHandle<()>>>,
    /// Module process ids observed while the daemon is alive, including restarts.
    /// These records are not authority to signal a later process with a reused id.
    modules: Mutex<BTreeSet<i32>>,
    pub events: Arc<Mutex<Vec<BusEvent>>>,
    observer: Mutex<Option<tokio::task::JoinHandle<()>>>,
    client: Mutex<Option<async_nats::Client>>,
    pub account: Mutex<Option<String>>,
    inputs: Inputs,
    window: u64,
    output: u64,
    model_address: String,
}

fn write_json(path: &Path, value: &Value) {
    std::fs::write(path, serde_json::to_vec_pretty(value).unwrap()).unwrap();
}

fn append(path: &Path) -> std::fs::File {
    std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .unwrap()
}

async fn wait_file(path: &Path, limit: Duration) -> bool {
    tokio::time::timeout(limit, async {
        while !path.exists() {
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    })
    .await
    .is_ok()
}

/// `(module_id, pid)` of every module the daemon has running, from the child
/// records it keeps for its own orphan sweep.
fn children(root: &Path) -> Vec<(String, i32)> {
    let Ok(bytes) = std::fs::read(root.join("data/cortexkit/run/live-children.json")) else {
        return Vec::new();
    };
    let value: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    value["children"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_default()
        .iter()
        .filter_map(|child| {
            let pid = child["pid"].as_i64()? as i32;
            // A recorded process that is gone no longer counts.
            let module = child["module_id"].as_str()?.to_owned();
            (unsafe { libc::kill(pid, 0) } == 0).then_some((module, pid))
        })
        .collect()
}

/// Magic Context stores a run starts on in place of the context fixture: a
/// `context.db` and ck-mc's `store.db`, both already prepared (for example by
/// `ck-mc offline move-session`). They're copied, never opened in place.
pub struct McStores {
    pub context: PathBuf,
    pub store: PathBuf,
}

impl Rig {
    pub async fn start(
        inputs: Inputs,
        root: &Path,
        model_address: &str,
        window: u64,
        output: u64,
    ) -> Arc<Self> {
        Self::start_with(inputs, root, model_address, window, output, None).await
    }

    /// The folders a run uses, created before anything starts, so a test can seed a
    /// project or a module's data before the daemon launches.
    pub fn prepare(root: &Path) {
        private_dir(root).unwrap();
        for name in [
            "home",
            "config",
            "config/cortexkit",
            "runtime",
            "data",
            "data/cortexkit",
            "data/cortexkit/magic-context",
            "cache",
            "state",
            "project",
        ] {
            private_dir(&root.join(name)).unwrap();
        }
        if root.join("project/.git").exists() {
            return;
        }
        let initialized = Command::new("git")
            .env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap())
            .env("HOME", root.join("home"))
            .args(["-c", "init.templateDir=", "init", "--quiet"])
            .arg(root.join("project"))
            .status()
            .unwrap();
        assert!(
            initialized.success(),
            "could not isolate the scratch project"
        );
    }

    /// Start a run, with Magic Context on `stores` when given and on a copy of the
    /// context fixture otherwise.
    pub async fn start_with(
        inputs: Inputs,
        root: &Path,
        model_address: &str,
        window: u64,
        output: u64,
        stores: Option<McStores>,
    ) -> Arc<Self> {
        Self::prepare(root);
        // Magic Context opens a copy of its stores; the originals are never opened.
        let context = root.join("data/cortexkit/magic-context/context.db");
        match stores {
            Some(stores) => {
                std::fs::copy(&stores.context, &context).unwrap();
                let store = root.join(MC_STORE_PATH);
                std::fs::create_dir_all(store.parent().unwrap()).unwrap();
                std::fs::copy(&stores.store, &store).unwrap();
            }
            None => {
                std::fs::copy(&inputs.fixture, &context).unwrap();
                assert_eq!(sha256_file(&context), MC_FIXTURE_SHA256);
            }
        }
        let bus = BusServer::start(BusOptions::default())
            .await
            .expect("private NATS bus (needs nats-server >= 2.10)");
        let rig = Arc::new(Self {
            root: root.into(),
            bus_identity: thalamus_harness_module::process_identity::read_identity(bus.pid())
                .unwrap()
                .expect("newly launched bus identity"),
            bus,
            daemon: Mutex::new(None),
            signer: Mutex::new(None),
            modules: Mutex::new(BTreeSet::new()),
            events: Arc::new(Mutex::new(Vec::new())),
            observer: Mutex::new(None),
            client: Mutex::new(None),
            account: Mutex::new(None),
            inputs,
            window,
            output,
            model_address: model_address.into(),
        });
        rig.launch().await;
        rig
    }

    pub fn project(&self) -> PathBuf {
        self.root.join("project")
    }

    pub fn connection_file(&self) -> PathBuf {
        self.root.join("runtime/subc-connection.json")
    }

    fn config(&self) -> Value {
        let root = &self.root;
        let harness_config = root.join("harness.json");
        write_json(
            &harness_config,
            &json!({
                "allowed_roots": [self.project()],
                "executable": self.inputs.opencode,
                "plugin": self.inputs.plugin,
                "providers": {"enabled_providers": ["fake"], "provider": {"fake": {
                    "npm": "@ai-sdk/openai-compatible", "name": "Loopback",
                    "options": {"baseURL": format!("http://{}/v1", self.model_address), "apiKey": "unused"},
                    "models": {
                        "fake": {"name": "Fake", "limit": {"context": self.window, "output": self.output}},
                        HISTORIAN_MODEL: {"name": "Scripted historian", "limit": {"context": HISTORIAN_WINDOW, "output": self.output}},
                    }
                }}},
                "native_tools": {"enabled": true, "connection_file": self.connection_file(), "project_root": self.project()}
            }),
        );
        let wrapper = root.join("harness-launch.py");
        let script = format!(
            r#"#!/usr/bin/env python3
import ctypes, json, os, pathlib, struct, subprocess, sys
child = subprocess.Popen([{program}] + sys.argv[1:], close_fds=False)
# Record the child the way process_identity reads it, while it cannot have been reaped.
if sys.platform == 'darwin':
    # proc_pidinfo(PROC_PIDTBSDINFO) fills the 136-byte struct proc_bsdinfo.
    info = ctypes.create_string_buffer(136)
    read = ctypes.CDLL('/usr/lib/libSystem.B.dylib').proc_pidinfo(child.pid, 3, ctypes.c_uint64(0), info, 136)
    pid, uid = struct.unpack_from('=I4xI', info.raw, 12)
    group, = struct.unpack_from('=I', info.raw, 100)
    seconds, micros = struct.unpack_from('=QQ', info.raw, 120)
    if read != 136 or pid != child.pid:
        sys.exit('cannot read the harness module identity')
    identity = dict(pid=child.pid, group=group, uid=uid, start='%d:%d' % (seconds, micros))
else:
    stat = pathlib.Path('/proc/%d/stat' % child.pid).read_text()
    fields = stat[stat.rfind(')') + 2:].split()
    boot = pathlib.Path('/proc/sys/kernel/random/boot_id').read_text().strip()
    identity = dict(pid=child.pid, group=int(fields[2]), uid=os.geteuid(), start=boot + ':' + fields[19])
pending = pathlib.Path({ledger} + '.pending')
pending.write_text(json.dumps(identity))
pending.chmod(0o600)
pending.replace({ledger})
status = child.wait()
sys.exit(status if status >= 0 else 128 - status)
"#,
            program = serde_json::to_string(&self.inputs.harness).unwrap(),
            ledger = serde_json::to_string(&root.join("harness-creation.json")).unwrap()
        );
        std::fs::write(&wrapper, script).unwrap();
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o700)).unwrap();
        let mut harness = Module::new("thalamus-harness", &wrapper);
        harness.reserved = true;
        harness.env.insert(
            "THALAMUS_HARNESS_CONFIG".into(),
            harness_config.display().to_string(),
        );
        harness.env.insert("CK_LOG".into(), "debug".into());
        // Magic Context reads its historian model from its user-tier config only.
        write_json(
            &root.join("config/cortexkit/magic-context.jsonc"),
            &json!({
                "historian": {"opencode": {"model": format!("fake/{HISTORIAN_MODEL}")}},
                "execute_threshold_percentage": EXECUTE_THRESHOLD_PERCENTAGE,
            }),
        );
        let mut mc = Module::new("magic-context", &self.inputs.mc);
        mc.reserved = true;
        mc.env.insert("CK_LOG".into(), "debug".into());
        mc.env.insert(
            "XDG_CONFIG_HOME".into(),
            root.join("config").display().to_string(),
        );
        mc.env.insert(
            "MAGIC_CONTEXT_STORAGE_DIR".into(),
            root.join("data/cortexkit/magic-context")
                .display()
                .to_string(),
        );
        let mut owner = Module::new(OWNER, &self.inputs.owner);
        owner.reserved = true;
        owner.env.insert(
            "CONFORMANCE_IDENTITY".into(),
            root.join(format!("{OWNER}.json")).display().to_string(),
        );
        let text = cortexkit_bus_testkit::subc_config(
            &self.inputs.ck_bus,
            &self.bus.ckbus_env(),
            &[harness, mc, owner],
        )
        .unwrap();
        let mut config: Value = serde_json::from_str(&text).unwrap();
        config["scope_authority_owners"] = json!([OWNER]);
        config["storage"] = json!({"backend": "sqlite", "data_home": root.join("data")});
        config
    }

    /// Start (or, on the same root, restart) the daemon and wait for the session
    /// owner's identity.
    async fn launch(&self) {
        let root = &self.root;
        for stale in [
            "runtime/subc-connection.json".to_string(),
            format!("{OWNER}.json"),
        ] {
            let _ = std::fs::remove_file(root.join(stale));
        }
        let machine = root.join("data/cortexkit/machine-id");
        if !machine.exists() {
            cortexkit_bus_testkit::write_machine_id(
                &root.join("data"),
                &cortexkit_bus_testkit::new_machine_id(),
            )
            .unwrap();
        }
        write_json(&root.join("config/cortexkit/subc.jsonc"), &self.config());
        let mut command = Command::new(ckdev_binary(&self.inputs.daemon));
        command
            .env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap())
            .env("HOME", root.join("home"))
            .env("XDG_CONFIG_HOME", root.join("config"))
            .env("XDG_DATA_HOME", root.join("data"))
            .env("XDG_RUNTIME_DIR", root.join("runtime"))
            .env("XDG_CACHE_HOME", root.join("cache"))
            .env("XDG_STATE_HOME", root.join("state"))
            .env("SUBC_PORT", "0")
            .env("SUBC_CGROUP_PLACEMENT", "disabled")
            .current_dir(root)
            .process_group(0)
            .stdout(append(&root.join("daemon.log")))
            .stderr(append(&root.join("daemon.stderr")));
        unsafe {
            command.pre_exec(|| {
                libc::umask(0o077);
                Ok(())
            });
        }
        *self.daemon.lock().unwrap() = Some(command.spawn().unwrap());
        assert!(
            wait_file(&self.connection_file(), Duration::from_secs(60)).await,
            "daemon connection file never appeared; stdout: {}; stderr: {}",
            std::fs::read_to_string(root.join("daemon.log")).unwrap_or_default(),
            std::fs::read_to_string(root.join("daemon.stderr")).unwrap_or_default()
        );
        // The throwaway claustrum signer ck-bus asks to sign module credentials.
        let signer = self.bus.trust.signer.clone();
        let connection = self.connection_file();
        *self.signer.lock().unwrap() = Some(tokio::spawn(async move {
            let _ = subc_client_rs::serve_with(&connection, signer.manifest(), signer).await;
        }));
        assert!(
            wait_file(&root.join(format!("{OWNER}.json")), Duration::from_secs(60)).await,
            "the scope owner never registered"
        );
        self.record_modules();
    }

    /// Record the daemon's current module processes.
    pub fn record_modules(&self) {
        let mut modules = self.modules.lock().unwrap_or_else(|p| p.into_inner());
        for (_, pid) in children(&self.root) {
            modules.insert(pid);
        }
    }

    /// Kill the harness module and wait for the daemon to start it again. Returns
    /// the old and new process ids.
    pub async fn restart_harness(&self) -> (i32, i32) {
        self.record_modules();
        let old_identity = self.harness_creation();
        let old = old_identity.pid as i32;
        assert!(thalamus_harness_module::process_identity::signal_process(
            &old_identity,
            libc::SIGKILL
        )
        .unwrap());
        let new = tokio::time::timeout(Duration::from_secs(90), async {
            loop {
                let new = self.harness_creation();
                if new != old_identity {
                    return new.pid as i32;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .expect("the daemon did not restart the harness module");
        self.record_modules();
        (old, new)
    }

    fn harness_creation(&self) -> thalamus_harness_module::process_identity::ProcessIdentity {
        serde_json::from_slice(
            &std::fs::read(self.root.join("harness-creation.json"))
                .expect("launch wrapper records its child"),
        )
        .unwrap()
    }

    /// The owner's daemon-issued consumer identity.
    pub fn owner_identity(&self) -> Value {
        serde_json::from_slice(&std::fs::read(self.root.join(format!("{OWNER}.json"))).unwrap())
            .unwrap()
    }

    /// A session-bound management route to the harness under the owner's scope.
    pub async fn route(&self, session: &str) -> super::route::Route {
        let request = json!({"op":"route.open","target":{"kind":"management_surface","module_id":"thalamus-harness"},"identity":{"project_root":self.project(),"harness":"opencode","session":session},"consumer_identity":self.owner_identity(),"scope":{"owner":{"kind":"reserved","module_id":OWNER},"ref":SCOPE_REF,"scope_epoch":1}});
        super::route::Route::open(&self.connection_file(), request)
            .await
            .expect("owner route")
    }

    /// Subscribe a private observer to every event on the account, using a credential
    /// ck-bus issues to the owner and a user key minted by the throwaway trust chain.
    pub async fn observe(&self) {
        use futures_util::StreamExt;
        let identity = self.owner_identity();
        let consumer = subc_client_rs::SubcConsumer::connect(
            &self.connection_file(),
            subc_client_rs::ConsumerOptions::default(),
        )
        .await
        .unwrap();
        let options = subc_client_rs::CallOptions {
            consumer_identity: Some(subc_client_rs::ConsumerIdentity {
                module_id: OWNER.into(),
                launch_nonce: identity["launch_nonce"].as_str().unwrap().into(),
            }),
            timeout: Duration::from_secs(5),
            ..Default::default()
        };
        let bind = subc_protocol::BindIdentity::new(self.root.clone(), "mc-live", "observer");
        let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
        let credential = loop {
            let reply = consumer
                .call(
                    subc_protocol::RouteTarget::ManagementSurface {
                        module_id: "ckbus".into(),
                    },
                    bind.clone(),
                    json!({"method":"ckbus.credential","params":{}})
                        .to_string()
                        .into_bytes(),
                    options.clone(),
                )
                .await;
            if let Ok(bytes) = reply {
                let value: Value = serde_json::from_slice(&bytes).unwrap();
                if value["result"]["jwt"].is_string() {
                    break value["result"].clone();
                }
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "observer credential never issued"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        };
        let key = nkeys::KeyPair::new_user();
        let jwt = self.bus.trust.user_jwt(
            &trust::box_root_id(),
            credential["account_public"].as_str().unwrap(),
            &key,
            trust::unix_now() - 60,
        );
        let client = async_nats::ConnectOptions::with_jwt(jwt, move |nonce| {
            let signature = key.sign(&nonce);
            async move { signature.map_err(async_nats::AuthError::new) }
        })
        .connect(&self.bus.url)
        .await
        .unwrap();
        let account = credential["acct"].as_str().unwrap().to_owned();
        let mut subscription = client
            .subscribe(format!("ck.{account}.event.>"))
            .await
            .unwrap();
        client.flush().await.unwrap();
        *self.account.lock().unwrap() = Some(account);
        *self.client.lock().unwrap() = Some(client.clone());
        let events = self.events.clone();
        *self.observer.lock().unwrap() = Some(tokio::spawn(async move {
            let _client = client;
            while let Some(message) = subscription.next().await {
                let headers = message
                    .headers
                    .as_ref()
                    .map(|headers| {
                        headers
                            .iter()
                            .map(|(name, values)| {
                                (
                                    name.to_string(),
                                    values.first().map(|v| v.to_string()).unwrap_or_default(),
                                )
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                events.lock().unwrap().push(BusEvent {
                    subject: message.subject.to_string(),
                    headers,
                    payload: message.payload.to_vec(),
                });
            }
        }));
        consumer.close().await;
    }

    /// The durable consumers on the account's EVENT stream, with their filters.
    pub async fn consumers(&self) -> Result<Vec<(String, Vec<String>)>, String> {
        use futures_util::StreamExt;
        let client = self.client.lock().unwrap().clone().ok_or("no observer")?;
        let account = self.account.lock().unwrap().clone().ok_or("no account")?;
        let context = async_nats::jetstream::new(client);
        let name = context
            .stream_by_subject(format!(
                "ck.{account}.event.thalamus-harness.compaction.advanced.v1"
            ))
            .await
            .map_err(|e| e.to_string())?;
        let stream = context.get_stream(&name).await.map_err(|e| e.to_string())?;
        let mut consumers = stream.consumers();
        let mut out = Vec::new();
        while let Some(info) = consumers.next().await {
            let info = info.map_err(|e| e.to_string())?;
            let mut filters = info.config.filter_subjects.clone();
            if !info.config.filter_subject.is_empty() {
                filters.push(info.config.filter_subject.clone());
            }
            out.push((
                info.name.clone(),
                filters
                    .into_iter()
                    .map(|f| f.replace(&account, "<acct>"))
                    .collect(),
            ));
        }
        Ok(out)
    }

    /// The bus events whose subject ends with `suffix`.
    pub fn events_ending(&self, suffix: &str) -> Vec<BusEvent> {
        self.events
            .lock()
            .unwrap()
            .iter()
            .filter(|e| e.subject.ends_with(suffix))
            .cloned()
            .collect()
    }

    /// Magic Context's own view of its compaction bus link, as its `health` answer
    /// reports it under `metrics.async_bus`. `None` when the daemon reports no such
    /// member, which means either the module served no health report or the module is
    /// not the build that exposes the link state.
    pub async fn mc_async_bus(&self) -> Option<Value> {
        let consumer = subc_client_rs::SubcConsumer::connect(
            &self.connection_file(),
            subc_client_rs::ConsumerOptions::default(),
        )
        .await
        .ok()?;
        let probe = consumer.supervisor_health_probe("magic-context").await;
        consumer.close().await;
        probe.ok()?.metrics?.get("async_bus").cloned()
    }

    /// Wait until Magic Context reports its compaction bus link connected, so the
    /// session's first Setup cannot be refused for a link that is still attaching.
    ///
    /// `Ok` carries the link value that was seen. An error is the reason waiting cannot
    /// succeed: no `async_bus` member at all (a module that never configured a bus, or a
    /// Magic Context build without the link report), or the deadline passing with the
    /// link still in whatever state it last reported.
    pub async fn wait_for_mc_bus(&self, limit: Duration) -> Result<Value, String> {
        let deadline = tokio::time::Instant::now() + limit;
        loop {
            match self.mc_async_bus().await {
                Some(link) if link["state"] == "connected" => return Ok(link),
                Some(_) if tokio::time::Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(250)).await;
                }
                Some(link) => return Err(format!("still not connected after {limit:?}: {link}")),
                None => {
                    return Err(
                        "Magic Context's health answer has no `async_bus` member: the probe did not configure a compaction bus, or Magic Context is not a build that reports its link"
                            .into(),
                    )
                }
            }
        }
    }

    /// Lines of Magic Context's own log that contain `needle`, in the order written.
    pub fn mc_log_lines(&self, needle: &str) -> Vec<String> {
        let dir = self.root.join("data/cortexkit/magic-context/logs");
        let mut files: Vec<PathBuf> = std::fs::read_dir(dir)
            .into_iter()
            .flatten()
            .flatten()
            .map(|entry| entry.path())
            .collect();
        files.sort();
        files
            .iter()
            .filter_map(|file| std::fs::read_to_string(file).ok())
            .flat_map(|text| {
                text.lines()
                    .filter(|line| line.contains(needle))
                    .map(str::to_owned)
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    /// Every SQLite file under the run's data home that holds `table`.
    pub fn stores_with(&self, table: &str) -> Vec<PathBuf> {
        fn walk(dir: &Path, out: &mut Vec<PathBuf>) {
            let Ok(entries) = std::fs::read_dir(dir) else {
                return;
            };
            for entry in entries.flatten() {
                let path = entry.path();
                if entry.file_type().is_ok_and(|t| t.is_dir()) {
                    walk(&path, out);
                } else if path
                    .extension()
                    .is_some_and(|e| e == "db" || e == "sqlite" || e == "sqlite3")
                {
                    out.push(path);
                }
            }
        }
        let mut files = Vec::new();
        walk(&self.root.join("data"), &mut files);
        files
            .into_iter()
            .filter(|path| {
                rusqlite::Connection::open_with_flags(
                    path,
                    rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
                )
                .and_then(|conn| {
                    conn.query_row(
                        "SELECT count(*) FROM sqlite_master WHERE type='table' AND name=?1",
                        [table],
                        |row| row.get::<_, i64>(0),
                    )
                })
                .is_ok_and(|n| n > 0)
            })
            .collect()
    }

    /// Run a read-only query against the harness module's store.
    pub fn query(&self, sql: &str) -> Vec<Vec<Value>> {
        let store = self
            .stores_with("harness_compaction_state")
            .into_iter()
            .next()
            .expect("the harness store");
        let conn = rusqlite::Connection::open_with_flags(
            store,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        let mut statement = conn.prepare(sql).unwrap();
        let columns = statement.column_count();
        statement
            .query_map([], |row| {
                Ok((0..columns)
                    .map(|i| match row.get_ref(i).unwrap() {
                        rusqlite::types::ValueRef::Null => Value::Null,
                        rusqlite::types::ValueRef::Integer(n) => json!(n),
                        rusqlite::types::ValueRef::Real(n) => json!(n),
                        rusqlite::types::ValueRef::Text(t) => {
                            json!(String::from_utf8_lossy(t))
                        }
                        rusqlite::types::ValueRef::Blob(b) => json!(b.len()),
                    })
                    .collect())
            })
            .unwrap()
            .map(Result::unwrap)
            .collect()
    }

    /// OpenCode's own native compaction marker for the session a run reached, read from
    /// the host's private database rather than from the runner's store: a cut that the
    /// runner recorded but never wrote to OpenCode would not change what OpenCode sends
    /// the model. `None` when no host database exists or holds no marker.
    ///
    /// The marker is the pair Magic Context's compaction hook expects: a message whose
    /// part is `type: "compaction"`, and the assistant message that answers it with
    /// `summary: true` (`compaction/opencode.rs` `marker_pair_of`).
    pub fn native_marker(&self) -> Option<Value> {
        for inventory in host_inventories(&self.root.join("data"), 8) {
            let Ok(entries) = std::fs::read_dir(&inventory) else {
                continue;
            };
            for entry in entries.flatten() {
                let name = entry.file_name();
                let name = name.to_string_lossy();
                if !(name.starts_with("opencode-host-") && name.ends_with(".json")) {
                    continue;
                }
                let Ok(bytes) = std::fs::read(entry.path()) else {
                    continue;
                };
                let Ok(record) = serde_json::from_slice::<Value>(&bytes) else {
                    continue;
                };
                let Some(state_dir) = record["state_dir"].as_str() else {
                    continue;
                };
                let Ok(databases) = std::fs::read_dir(Path::new(state_dir).join("data/opencode"))
                else {
                    continue;
                };
                for database in databases.flatten() {
                    let path = database.path();
                    let file = path.file_name().map(|n| n.to_string_lossy().into_owned());
                    if !file.is_some_and(|n| n.starts_with("opencode") && n.ends_with(".db")) {
                        continue;
                    }
                    let Ok(conn) = rusqlite::Connection::open_with_flags(
                        &path,
                        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
                    ) else {
                        continue;
                    };
                    let Ok(mut statement) = conn.prepare(
                        "SELECT id, data FROM message WHERE data LIKE '%\"summary\":true%'",
                    ) else {
                        continue;
                    };
                    let rows: Vec<Value> = statement
                        .query_map([], |row| {
                            let id: String = row.get(0)?;
                            let data: String = row.get(1)?;
                            Ok(json!({"id": id, "data": serde_json::from_str::<Value>(&data).unwrap_or(Value::Null)}))
                        })
                        .map(|rows| rows.flatten().collect())
                        .unwrap_or_default();
                    if !rows.is_empty() {
                        return Some(
                            json!({"database": path.display().to_string(), "markers": rows}),
                        );
                    }
                }
            }
        }
        None
    }

    /// Let the daemon close module connections before stopping local observers.
    /// Planned shutdown invokes each runner's owned-host stop path, not a PID scan.
    /// Only the daemon child and creation-recorded harness may be signalled;
    /// other module processes are reported, never signalled from their saved PIDs.
    pub fn stop(&self) {
        self.record_modules();
        let shutdown_error = self
            .daemon
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take()
            .and_then(|mut daemon| daemon_shutdown::stop(&mut daemon, true).err());
        if let Some(observer) = self
            .observer
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take()
        {
            observer.abort();
        }
        if let Some(signer) = self.signer.lock().unwrap_or_else(|p| p.into_inner()).take() {
            signer.abort();
        }
        if let Ok(bytes) = std::fs::read(self.root.join("harness-creation.json")) {
            if let Ok(identity) = serde_json::from_slice(&bytes) {
                let _ = thalamus_harness_module::process_identity::signal_process(
                    &identity,
                    libc::SIGKILL,
                );
            }
        }
        for pid in std::mem::take(&mut *self.modules.lock().unwrap_or_else(|p| p.into_inner())) {
            eprintln!("module process {pid} started by the daemon may be left running; it is not signalled");
        }
        // The inventory sweep removes gone-server records and reports live
        // dead-owner hosts; it signals none. Normal host cleanup belongs to the
        // owning runner's planned shutdown, or its host owner-socket supervisor.
        let data = self.root.join("data");
        let _ = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            for inventory in host_inventories(&data, 8) {
                let _ = runtime.block_on(thalamus_harness_opencode::host::sweep(inventory));
            }
        })
        .join();
        if let Some(error) = shutdown_error {
            eprintln!("KIT_TEARDOWN_FAILURE {error}");
            if !std::thread::panicking() {
                panic!("planned daemon shutdown failed: {error}");
            }
        }
    }
}

impl Drop for Rig {
    fn drop(&mut self) {
        self.stop();
    }
}

fn host_inventories(dir: &Path, depth: usize) -> Vec<PathBuf> {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return Vec::new();
    };
    let mut found = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        if !entry.file_type().is_ok_and(|t| t.is_dir()) {
            continue;
        }
        if entry.file_name() == "hosts" {
            found.push(path);
        } else if depth > 0 {
            found.extend(host_inventories(&path, depth - 1));
        }
    }
    found
}
