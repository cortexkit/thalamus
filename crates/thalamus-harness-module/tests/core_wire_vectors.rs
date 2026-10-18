//! Exact wire bytes prefrontal core pins for the harness module. Each constant is also
//! listed, with its meaning, in `docs/harness-core-wire-vectors.md`; change both together.
//! The tests prove the module's own code produces or accepts exactly these bytes.
#![cfg(unix)]
use async_trait::async_trait;
use cortexkit_store_types::{Isolation, StorageBackend, StorageDescriptor};
use serde_json::{json, Value};
use std::{
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};
use subc_protocol::{Flags, Frame, FrameType, ModuleHelloAckBody, Priority};
use subc_transport::write_frame;
use thalamus_harness::{contract::*, ledger::*};
use thalamus_harness_module::{
    core_client::{drain_once, management_envelope, CoreClient, CoreError, RECEIPT_OP},
    health::Health,
    management::{OpenHarness, OpenModel, OpenParams, Request, SessionDescription, SharedLedger},
    opencode::{Config, Manager},
    wire, MODULE_ID,
};
#[path = "support/native_catalog.rs"]
mod native_catalog;
#[path = "support/scratch.rs"]
mod scratch;

/// `harness.open` for OpenCode with a starting model.
const OPEN_OPENCODE: &[u8] = br#"{"method":"harness.open","params":{"harness":"opencode","project_root":"/work/project","model":{"id":"claude-sonnet-4-5","provider":"anthropic"}}}"#;
/// `harness.open` for Pi, without a model.
const OPEN_PI: &[u8] =
    br#"{"method":"harness.open","params":{"harness":"pi","project_root":"/work/project"}}"#;
const OPEN_PI_NATIVE_EMPTY: &[u8] = br#"{"method":"harness.open","params":{"harness":"pi","project_root":"/work/project","native_tools":[]}}"#;
const OPEN_PI_NATIVE_TOOLS: &[u8] = br#"{"method":"harness.open","params":{"harness":"pi","project_root":"/work/project","native_tools":[{"capabilities":["code.read/v1"],"preset":"worker"}]}}"#;
const OPEN_MISSING_ROOT: &[u8] = br#"{"method":"harness.open","params":{"harness":"opencode"}}"#;
const OPEN_RELATIVE_ROOT: &[u8] =
    br#"{"method":"harness.open","params":{"harness":"opencode","project_root":"work/project"}}"#;

const OPEN_CORE: &[u8] = br#"{"method":"harness.open","params":{"harness":"opencode","project_root":"/work/project","scope":{"owner":{"kind":"reserved","module_id":"prefrontal-core"},"ref":"worker","epoch":1},"open_id":"e3c5f960-d53d-4eca-8eb4-c1d92ebcc060","system":"Frozen worker instructions.","agent":"plan","permissions":{"deny":["bash",{"read":{"*.secret":"deny"}}]},"disabled_builtins":["edit"]}}"#;
const REPLY_CORE: &[u8] = br#"{"result":{"applied":{"agent":true,"disabled_builtins":true,"permissions":true,"system":true},"native_tools":[],"ok":true,"session":{"host":{"harness":"opencode","id":"host-vector"},"id":"session-vector","native_id":"ses_vector"},"session_ref":"0123456789abcdef0123456789abcdef"}}"#;
const REPLY_PRE_ADMISSION_HOST_LOST: &[u8] = br#"{"result":{"ended":"host_lost","error":"host_lost","ok":false,"session":{"id":"session-vector"}}}"#;
const REFUSAL_OPEN_ID_CONFLICT: &[u8] = br#"{"result":{"error":"open_id_conflict","ok":false}}"#;
const REFUSAL_OPEN_ID_REQUIRED: &[u8] = br#"{"result":{"error":"open_id_required","ok":false}}"#;
const REFUSAL_BOOTSTRAP_UNSUPPORTED: &[u8] =
    br#"{"result":{"error":"bootstrap_unsupported","field":"agent","ok":false}}"#;
const REFUSAL_BOOTSTRAP_INVALID: &[u8] =
    br#"{"result":{"error":"bootstrap_invalid","field":"permissions","ok":false}}"#;
const SESSION_HOST_LOST: &[u8] = br#"{"ended":"host_lost","harness":"opencode","lane":"v1","model":null,"native_id":"ses_vector","native_tools":[],"project_root":"/work/project","session":"session-vector","turn_end_quality":"weak","version":"1.18.35"}"#;
const OWNER_DELETE: &[u8] = br#"{"method":"harness.delete","params":{"session":"session-vector"}}"#;
const DELETE_RECORD_INVALID: &[u8] = br#"{"result":{"ok":false,"session":"session-vector","steps":[{"code":"module_record_invalid","result":"failed","retryable":false,"step":"mc_state"},{"result":"not_attempted","step":"host_history"},{"result":"not_attempted","step":"module_record"}]}}"#;

const OPEN_NATIVE_NAMES: &[u8] = br#"{"method":"harness.open","params":{"harness":"opencode","project_root":"/work/project","native_tools":[{"capabilities":["code.read/v1","code.edit/v1"],"preset":"worker","params":{"confine":"root"},"allow":["read","missing"]}]}}"#;
const OPEN_NATIVE_ALL: &[u8] = br#"{"method":"harness.open","params":{"harness":"opencode","project_root":"/work/project","native_tools":[{"capabilities":["code.read/v1","code.edit/v1"],"allow":"all"}]}}"#;
const OPEN_NATIVE_DEFAULT_ALLOW: &[u8] = br#"{"method":"harness.open","params":{"harness":"opencode","project_root":"/work/project","native_tools":[{"capabilities":["code.read/v1"]}]}}"#;
const OPEN_NATIVE_EMPTY: &[u8] = br#"{"method":"harness.open","params":{"harness":"opencode","project_root":"/work/project","native_tools":[]}}"#;
const OPEN_NATIVE_ZERO: &[u8] = br#"{"method":"harness.open","params":{"harness":"opencode","project_root":"/work/project","native_tools":[{"capabilities":["code.read/v1"],"allow":["missing"]}]}}"#;
const OPEN_NATIVE_UNKNOWN_PRESET: &[u8] = br#"{"method":"harness.open","params":{"harness":"opencode","project_root":"/work/project","native_tools":[{"capabilities":["code.read/v1"],"preset":"unknown"}]}}"#;
const OPEN_NATIVE_PRESET_SCOPED: &[u8] = br#"{"method":"harness.open","params":{"harness":"opencode","project_root":"/work/project","native_tools":[{"capabilities":["helper.ask/v1"],"preset":"worker","params":{"scope":"project"}}]}}"#;
const OPEN_NATIVE_SPANS: &[u8] = br#"{"method":"harness.open","params":{"harness":"opencode","project_root":"/work/project","native_tools":[{"capabilities":["code.read/v1","repository.read/v1"]}]}}"#;
const OPEN_NATIVE_COLLISION: &[u8] = br#"{"method":"harness.open","params":{"harness":"opencode","project_root":"/work/project","native_tools":[{"capabilities":["code.read/v1"]},{"capabilities":["repository.read/v1"]}]}}"#;
const REPLY_NATIVE_ABSENT: &[u8] = br#"{"result":{"applied":{"agent":false,"disabled_builtins":false,"permissions":false,"system":false},"native_tools":[],"ok":true,"session":{"host":{"harness":"opencode","id":"host-vector"},"id":"session-vector","native_id":"ses_vector"},"session_ref":"0123456789abcdef0123456789abcdef"}}"#;
const REPLY_NATIVE_NAMES: &[u8] = br#"{"result":{"applied":{"agent":false,"disabled_builtins":false,"permissions":false,"system":false},"native_tools":[{"dropped":["missing"],"module_id":"aft","names":["read"],"preset":"worker"}],"ok":true,"session":{"host":{"harness":"opencode","id":"host-vector"},"id":"session-vector","native_id":"ses_vector"},"session_ref":"0123456789abcdef0123456789abcdef"}}"#;
const REPLY_NATIVE_ALL: &[u8] = br#"{"result":{"applied":{"agent":false,"disabled_builtins":false,"permissions":false,"system":false},"native_tools":[{"dropped":[],"module_id":"aft","names":["read","edit"],"preset":null}],"ok":true,"session":{"host":{"harness":"opencode","id":"host-vector"},"id":"session-vector","native_id":"ses_vector"},"session_ref":"0123456789abcdef0123456789abcdef"}}"#;
const REPLY_NATIVE_DEFAULT_ALLOW: &[u8] = br#"{"result":{"applied":{"agent":false,"disabled_builtins":false,"permissions":false,"system":false},"native_tools":[{"dropped":[],"module_id":"aft","names":["read"],"preset":null}],"ok":true,"session":{"host":{"harness":"opencode","id":"host-vector"},"id":"session-vector","native_id":"ses_vector"},"session_ref":"0123456789abcdef0123456789abcdef"}}"#;
const REPLY_NATIVE_ZERO: &[u8] = br#"{"result":{"applied":{"agent":false,"disabled_builtins":false,"permissions":false,"system":false},"native_tools":[{"dropped":["missing"],"module_id":"aft","names":[],"preset":null}],"ok":true,"session":{"host":{"harness":"opencode","id":"host-vector"},"id":"session-vector","native_id":"ses_vector"},"session_ref":"0123456789abcdef0123456789abcdef"}}"#;
const REPLY_NATIVE_PRESET_SCOPED: &[u8] = br#"{"result":{"applied":{"agent":false,"disabled_builtins":false,"permissions":false,"system":false},"native_tools":[{"dropped":[],"module_id":"aft","names":["ask"],"preset":"worker"}],"ok":true,"session":{"host":{"harness":"opencode","id":"host-vector"},"id":"session-vector","native_id":"ses_vector"},"session_ref":"0123456789abcdef0123456789abcdef"}}"#;
const REPLY_NATIVE_DISABLED: &[u8] = br#"{"result":{"applied":{"agent":false,"disabled_builtins":false,"permissions":false,"system":false},"native_tools":[],"native_tools_disabled":true,"ok":true,"session":{"host":{"harness":"opencode","id":"host-vector"},"id":"session-vector","native_id":"ses_vector"},"session_ref":"0123456789abcdef0123456789abcdef"}}"#;
const REPLY_NATIVE_UNREACHABLE: &[u8] = br#"{"result":{"applied":{"agent":false,"disabled_builtins":false,"permissions":false,"system":false},"native_tools":[{"dropped":[],"module_id":"aft","names":["read"],"preset":null}],"ok":true,"session":{"host":{"harness":"opencode","id":"host-vector"},"id":"session-vector","native_id":"ses_vector"},"session_ref":"0123456789abcdef0123456789abcdef","unreachable":["restricted"]}}"#;
const REFUSAL_NATIVE_SCOPE_UNSERVED: &[u8] = br#"{"result":{"capability":"code.read/v1","error":"capability_unserved","ok":false,"unreachable":["aft"]}}"#;
const REFUSAL_NATIVE_UNSERVED: &[u8] =
    br#"{"result":{"capability":"code.read/v1","error":"capability_unserved","ok":false}}"#;
const REFUSAL_NATIVE_AMBIGUOUS: &[u8] = br#"{"result":{"capability":"code.read/v1","error":"capability_ambiguous","module_ids":["aft","repository"],"ok":false}}"#;
const REFUSAL_NATIVE_SPANS: &[u8] =
    br#"{"result":{"error":"entry_spans_providers","module_ids":["aft","repository"],"ok":false}}"#;
const REFUSAL_NATIVE_PRESET: &[u8] = br#"{"result":{"error":"native_preset_invalid","module_id":"aft","ok":false,"preset":"unknown"}}"#;
const REFUSAL_NATIVE_COLLISION: &[u8] =
    br#"{"result":{"error":"native_tool_name_collision","name":"read","ok":false}}"#;

/// Management reply bodies. The module wraps every operation result in `result`, and the
/// object keys are sorted.
const REFUSAL_PROJECT_ROOT_MISSING: &[u8] =
    br#"{"result":{"error":"project_root_missing","ok":false}}"#;
const REFUSAL_PROJECT_ROOT_RELATIVE: &[u8] =
    br#"{"result":{"error":"project_root_relative","ok":false}}"#;
const REFUSAL_PI_NATIVE_TOOLS: &[u8] =
    br#"{"result":{"error":"native_tools_unsupported_harness","ok":false}}"#;
const EXECUTION_ROUTE_STAMP: &[u8] = br#"{"consumer_identity":{"launch_nonce":"test-nonce","module_id":"thalamus-harness"},"identity":{"harness":"opencode","project_root":"/work/project","session":"ses_vector"},"op":"route.open","role_versions":{"tool-provider":"v1"},"scope":{"owner":{"kind":"reserved","module_id":"prefrontal-core"},"ref":"vector","scope_epoch":1},"target":{"kind":"tool_provider","module_id":"aft"}}"#;
const REFUSAL_NO_ADAPTER: &[u8] = br#"{"result":{"error":"no_adapter","ok":false}}"#;
const REFUSAL_PROJECT_ROOT_NOT_ALLOWED: &[u8] =
    br#"{"result":{"error":"project_root_not_allowed","ok":false}}"#;

/// `delivery.receipt` envelopes, exactly as the receipt outbox sends them to core.
const RECEIPT_WITHDRAWN_BY_INTERRUPT: &[u8] = br#"{"method":"delivery.receipt","params":{"sequence":1,"recipient":{"recipient":"core","effect_id":"effect-withdrawn"},"receipt":{"request":{"delivery_id":"effect-withdrawn","session":"session-vector","class":"queue","origin":"person","text":"hello","caller":{"caller":"core"},"hold_limit":null},"state":{"state":"not_sent","reason":{"reason":"withdrawn_by_interrupt"}},"accepted_at":10,"hold_deadline":60010,"updated_at":12},"resolution":false}}"#;
const RECEIPT_HOST_EXITED_BEFORE_LANDING: &[u8] = br#"{"method":"delivery.receipt","params":{"sequence":2,"recipient":{"recipient":"core","effect_id":"effect-host-exited"},"receipt":{"request":{"delivery_id":"effect-host-exited","session":"session-vector","class":"steer","origin":"person","text":"hello","caller":{"caller":"core"},"hold_limit":null},"state":{"state":"not_sent","reason":{"reason":"host_exited_before_landing"}},"accepted_at":10,"hold_deadline":60010,"updated_at":13},"resolution":true}}"#;
const RECEIPT_NOTICE_LANDED_NATIVE: &[u8] = br#"{"method":"delivery.receipt","params":{"sequence":1,"recipient":{"recipient":"core","effect_id":"effect-notice"},"receipt":{"request":{"delivery_id":"effect-notice","session":"session-vector","class":"steer","origin":"system_notice","text":"notice text","caller":{"caller":"core"},"hold_limit":null},"state":{"state":"landed","via":"native","evidence":{"evidence":"host_history","message_id":"msg_host_entry"}},"accepted_at":10,"hold_deadline":60010,"updated_at":12},"resolution":false}}"#;

/// One entry of `harness.describe`'s `sessions` array.
const SESSION_WEAK: &[u8] = br#"{"harness":"opencode","lane":"v1","model":{"id":"claude-sonnet-4-5","provider":"anthropic"},"native_id":"ses_vector","native_tools":[],"project_root":"/work/project","session":"session-vector","turn_end_quality":"weak","version":"1.18.35"}"#;
const SESSION_STRONG: &[u8] = br#"{"harness":"opencode","lane":"v2","model":null,"native_id":"ses_vector","native_tools":[],"project_root":"/work/project","session":"session-vector","turn_end_quality":"strong","version":"2.0.26"}"#;

fn ledger(label: &str) -> SharedLedger {
    let path = scratch::scratch(label).join("store.db");
    ledger_at(&path)
}
fn ledger_at(path: &Path) -> SharedLedger {
    let ack = ModuleHelloAckBody {
        negotiated_ver: 2,
        subc_ops: vec![],
        subc_capabilities: vec![],
        machine_id: None,
        storage: Some(
            serde_json::to_value(StorageDescriptor {
                module_id: MODULE_ID.into(),
                storage_namespace: MODULE_ID.into(),
                isolation: Isolation::Module,
                backend: StorageBackend::Sqlite {
                    path: path.display().to_string(),
                },
            })
            .unwrap(),
        ),
    };
    let (_store, ledger, _root) = wire::open_ledger(&ack).unwrap();
    ledger
}

/// Records every body the outbox sends and acknowledges each one.
#[derive(Default)]
struct Core {
    calls: Mutex<Vec<(String, Vec<u8>)>>,
}
#[async_trait]
impl CoreClient for Core {
    async fn call(&self, op: &str, body: Vec<u8>) -> Result<Vec<u8>, CoreError> {
        self.calls.lock().unwrap().push((op.into(), body));
        Ok(if op == thalamus_harness_module::core_client::CURRENT_OP {
            br#"{"current":true}"#.to_vec()
        } else {
            br#"{"ok":true}"#.to_vec()
        })
    }
}

/// A management connection to the module's real frame loop. `send` returns the reply body.
struct Connection {
    daemon: tokio::io::DuplexStream,
    replies: tokio::sync::mpsc::Receiver<Frame>,
    task: tokio::task::JoinHandle<Result<(), thalamus_harness_module::Error>>,
    corr: u64,
}
impl Connection {
    fn start(ledger: SharedLedger, manager: Option<Arc<Manager>>) -> Self {
        let (daemon, mut reader) = tokio::io::duplex(64 * 1024);
        let (tx, replies) = tokio::sync::mpsc::channel(64);
        let task = tokio::spawn(async move {
            wire::serve_with_manager(
                &mut reader,
                &tx,
                Some(ledger),
                Arc::new(Health::default()),
                manager,
            )
            .await
        });
        Self {
            daemon,
            replies,
            task,
            corr: 1,
        }
    }
    async fn frame(&mut self, channel: u16, epoch: u32, body: &[u8]) -> Frame {
        self.corr += 1;
        let frame = Frame::build(
            FrameType::Request,
            Flags::new(false, Priority::Interactive, false),
            channel,
            epoch,
            self.corr,
            body.to_vec(),
        )
        .unwrap();
        write_frame(&mut self.daemon, &frame).await.unwrap();
        let reply = tokio::time::timeout(Duration::from_secs(10), self.replies.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(reply.header.corr, self.corr);
        reply
    }
    /// Bind the management route the daemon would bind for an authenticated caller.
    async fn bind(&mut self) {
        let bind = json!({"op":"route.bind","route_channel":3,"epoch":7,"target":{"kind":"management_surface","module_id":MODULE_ID},"identity":{"project_root":"/work/project","harness":"opencode","session":"management"},"principal":{"kind":"direct"},"scope":null});
        let reply = self.frame(0, 0, bind.to_string().as_bytes()).await;
        assert_eq!(reply.header.ty, FrameType::Response);
    }
    async fn send(&mut self, body: &[u8]) -> Vec<u8> {
        let reply = self.frame(3, 7, body).await;
        assert_eq!(
            reply.header.ty,
            FrameType::Response,
            "{}",
            String::from_utf8_lossy(&reply.body)
        );
        reply.body.to_vec()
    }
    async fn stop(self) {
        drop(self.daemon);
        assert!(self.task.await.unwrap().is_ok());
    }
}

struct Scratch(PathBuf);
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
/// The fake OpenCode server the module's own lifecycle tests use, with bridge admission.
fn fake_config(root: &Path) -> Config {
    use std::os::unix::fs::PermissionsExt;
    let executable = root.join("opencode");
    std::fs::write(
        &executable,
        include_str!("../../thalamus-harness-opencode/src/host/fake_opencode.py").replace(
            r#"result = {"id": "ses_fake"}"#,
            r#"result = {"id": "ses_fake", "directory": self.headers.get("x-opencode-directory")}"#,
        ),
    )
    .unwrap();
    std::fs::set_permissions(&executable, std::fs::Permissions::from_mode(0o700)).unwrap();
    std::fs::write(
        root.join("options.json"),
        json!({"bridge":true}).to_string(),
    )
    .unwrap();
    let plugin = root.join("plugin.mjs");
    std::fs::write(&plugin, "export default async function() { return {} }").unwrap();
    Config {
        allowed_roots: vec![root.to_owned()],
        session_events: false,
        opencode2: None,
        pi: None,
        claude_code: None,
        executable,
        plugin,
        providers: json!({}),
        magic_context: Default::default(),
        native_tools: Default::default(),
        mc_relay: Default::default(),
        mc_ui: Default::default(),
        mc_historian: false,
        mc_dreamer: false,
        user_bridge: Default::default(),
    }
}
/// Stops the manager's private hosts even when an assertion fails first. A separate runtime
/// lets shutdown verify each host's identity and wait for it to exit.
struct Stopping(Arc<Manager>);
impl Drop for Stopping {
    fn drop(&mut self) {
        let manager = self.0.clone();
        let _ = std::thread::spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(manager.shutdown());
        })
        .join();
    }
}
fn manager(root: &Path, config: Config, ledger: SharedLedger) -> Arc<Manager> {
    Arc::new(
        Manager::new(
            config,
            root.to_path_buf(),
            ledger,
            Arc::new(Core::default()),
            Arc::new(Health::default()),
        )
        .unwrap(),
    )
}

fn open_params(bytes: &[u8]) -> OpenParams {
    match serde_json::from_slice::<Request>(bytes).unwrap() {
        Request::Open { params } => params,
        other => panic!("not an open request: {other:?}"),
    }
}
fn reencode_open(params: &OpenParams) -> Vec<u8> {
    management_envelope("harness.open", &serde_json::to_vec(params).unwrap()).unwrap()
}

// Live hosts need a real directory on every platform; decoding/re-encoding above pins the literal path.
fn request_at_project(vector: &[u8], root: &Path) -> Vec<u8> {
    let mut request: Value = serde_json::from_slice(vector).unwrap();
    request["params"]["project_root"] = json!(root);
    serde_json::to_vec(&request).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pre_admission_module_crash_replays_failed_host_lost_vector() {
    use std::os::unix::process::CommandExt;
    const CHILD: &str = "THALAMUS_OPEN_PRE_ADMISSION_CHILD";
    const NAME: &str = "pre_admission_module_crash_replays_failed_host_lost_vector";
    if let Some(path) = std::env::var_os(CHILD) {
        let root = PathBuf::from(path);
        let config = fake_config(&root);
        let script = std::fs::read_to_string(&config.executable).unwrap();
        let (shebang, rest) = script.split_once('\n').unwrap();
        let probe = format!(
            "import pathlib, sqlite3, time\nassert sqlite3.connect({:?}).execute('SELECT count(*) FROM harness_open_request').fetchone()[0] == 1\npathlib.Path({:?}).write_text('reserved; no native session')\ntime.sleep(120)\n",
            root.join("store.db").to_str().unwrap(),
            root.join("before-native-admission").to_str().unwrap(),
        );
        std::fs::write(&config.executable, format!("{shebang}\n{probe}{rest}")).unwrap();
        let live = manager(&root, config, ledger_at(&root.join("store.db")));
        let request = serde_json::from_slice(&request_at_project(OPEN_CORE, &root)).unwrap();
        let caller = json!({"principal":{"kind":"reserved","module_id":"prefrontal-core"},"scope":{"owner":{"kind":"reserved","module_id":"prefrontal-core"},"ref":"worker"}}).to_string();
        let _ =
            thalamus_harness_module::management::dispatch_live(request, Some(&caller), &live).await;
        panic!("the parent must kill the module process before native admission");
    }

    // The child owns the real module manager and store. Its host probe observes the
    // durable reservation before blocking, so termination exercises the startup crash window.
    let root = Scratch(scratch::scratch("pre-admission-crash"));
    let log = std::fs::File::create(root.0.join("module.log")).unwrap();
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", NAME, "--nocapture"])
        .env(CHILD, &root.0)
        .stdout(log.try_clone().unwrap())
        .stderr(log)
        .process_group(0)
        .spawn()
        .unwrap();
    struct ChildGroup(std::process::Child);
    impl Drop for ChildGroup {
        fn drop(&mut self) {
            // The unreaped child still owns this process-group id; include the blocked probe.
            unsafe {
                libc::kill(-(self.0.id() as i32), libc::SIGKILL);
            }
            let _ = self.0.wait();
        }
    }
    let mut child = ChildGroup(child);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while !root.0.join("before-native-admission").exists() {
        assert!(
            child.0.try_wait().unwrap().is_none(),
            "module child exited: {}",
            std::fs::read_to_string(root.0.join("module.log")).unwrap()
        );
        assert!(
            tokio::time::Instant::now() < deadline,
            "host probe did not reach the durable reservation"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    drop(child);
    let shared = ledger_at(&root.0.join("store.db"));
    let rows = shared.lock().unwrap().open_records::<Value>(None).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].metadata["description"]["native_id"], "");
    let reserved = rows[0].session.clone();
    let live = Stopping(manager(&root.0, fake_config(&root.0), shared.clone()));
    let mut connection = Connection::start(shared, Some(live.0.clone()));
    let bind = json!({"op":"route.bind","route_channel":3,"epoch":7,"target":{"kind":"management_surface","module_id":MODULE_ID},"identity":{"project_root":root.0,"harness":"opencode","session":"management"},"principal":{"kind":"reserved","module_id":"prefrontal-core"},"scope":{"owner":{"kind":"reserved","module_id":"prefrontal-core"},"ref":"worker","scope_epoch":1,"kind":"head","owner_authorized":true}});
    connection.frame(0, 0, bind.to_string().as_bytes()).await;
    let retry = tokio::time::timeout(
        Duration::from_secs(10),
        connection.send(&request_at_project(OPEN_CORE, &root.0)),
    )
    .await
    .unwrap();
    let mut reply: Value = serde_json::from_slice(&retry).unwrap();
    assert_eq!(reply["result"]["session"]["id"], reserved.0);
    reply["result"]["session"]["id"] = json!("session-vector");
    assert_eq!(
        serde_json::to_vec(&reply).unwrap(),
        REPLY_PRE_ADMISSION_HOST_LOST
    );
    assert_eq!(
        connection
            .send(&request_at_project(OPEN_CORE, &root.0))
            .await,
        retry
    );
    assert_eq!(live.0.admitted_count().await, 0);
    connection.stop().await;
}

#[tokio::test]
async fn core_open_bootstrap_retry_and_host_lost_vectors() {
    let root = Scratch(scratch::scratch("core-open-vectors"));
    assert_eq!(reencode_open(&open_params(OPEN_CORE)), OPEN_CORE);
    let shared = ledger("core-open-vectors");
    let config = fake_config(&root.0);
    let live = Stopping(manager(&root.0, config.clone(), shared.clone()));
    let mut connection = Connection::start(shared.clone(), Some(live.0.clone()));
    let principal = json!({"kind":"reserved","module_id":"prefrontal-core"});
    let scope = subc_protocol::scope::ScopeStamp::new(
        serde_json::from_value(principal.clone()).unwrap(),
        "worker",
        1,
        subc_protocol::scope::ScopeKind::Head,
    )
    .with_owner_authorized(true);
    let bind = json!({"op":"route.bind","route_channel":3,"epoch":7,"target":{"kind":"management_surface","module_id":MODULE_ID},"identity":{"project_root":"/work/project","harness":"opencode","session":"management"},"principal":principal,"scope":scope});
    assert_eq!(
        connection
            .frame(0, 0, bind.to_string().as_bytes())
            .await
            .header
            .ty,
        FrameType::Response
    );
    let request = request_at_project(OPEN_CORE, &root.0);
    let mut missing_id: Value = serde_json::from_slice(&request).unwrap();
    missing_id["params"]
        .as_object_mut()
        .unwrap()
        .remove("open_id");
    assert_eq!(
        connection.send(missing_id.to_string().as_bytes()).await,
        REFUSAL_OPEN_ID_REQUIRED
    );
    let reply = connection.send(&request).await;
    assert_eq!(connection.send(&request).await, reply);
    let mut normalized: Value = serde_json::from_slice(&reply).unwrap();
    let expected_ref = thalamus_harness::session_events::SessionBinding::new(
        HarnessIdentity::Opencode,
        &root.0.to_string_lossy(),
        normalized["result"]["session"]["native_id"]
            .as_str()
            .unwrap(),
        None,
    )
    .unwrap()
    .session_ref;
    assert_eq!(normalized["result"]["session_ref"], expected_ref.as_str());
    normalized["result"]["session"]["id"] = json!("session-vector");
    normalized["result"]["session"]["native_id"] = json!("ses_vector");
    normalized["result"]["session"]["host"]["id"] = json!("host-vector");
    normalized["result"]["session_ref"] = json!("0123456789abcdef0123456789abcdef");
    assert_eq!(serde_json::to_vec(&normalized).unwrap(), REPLY_CORE);
    let mut changed: Value = serde_json::from_slice(&request).unwrap();
    changed["params"]["system"] = json!("Different instructions.");
    assert_eq!(
        connection.send(changed.to_string().as_bytes()).await,
        REFUSAL_OPEN_ID_CONFLICT
    );
    changed["params"]["open_id"] = json!("b64010bf-13fb-4433-a6b1-28a0c8be9d68");
    changed["params"]["harness"] = json!("pi");
    assert_eq!(
        connection.send(changed.to_string().as_bytes()).await,
        REFUSAL_BOOTSTRAP_UNSUPPORTED
    );
    changed["params"]["permissions"] = json!({"deny":[{"bash":"allow"}]});
    assert_eq!(
        connection.send(changed.to_string().as_bytes()).await,
        REFUSAL_BOOTSTRAP_INVALID
    );
    let mut rotated_bind = bind.clone();
    rotated_bind["epoch"] = json!(8);
    rotated_bind["scope"]["scope_epoch"] = json!(2);
    connection
        .frame(0, 0, rotated_bind.to_string().as_bytes())
        .await;
    let stale = connection.frame(3, 7, &request).await;
    assert_eq!(
        serde_json::from_slice::<Value>(&stale.body).unwrap()["result"]["error"],
        "scope_owner_mismatch"
    );
    let stale_scope = connection.frame(3, 8, &request).await;
    assert_eq!(
        serde_json::from_slice::<Value>(&stale_scope.body).unwrap()["result"]["error"],
        "scope_not_carrier"
    );
    let mut rotated_request: Value = serde_json::from_slice(&request).unwrap();
    rotated_request["params"]["scope"]["epoch"] = json!(2);
    assert_eq!(
        connection
            .frame(3, 8, rotated_request.to_string().as_bytes())
            .await
            .body
            .as_slice(),
        reply.as_slice()
    );
    connection.stop().await;
    live.0.shutdown().await;
    let restarted = Stopping(manager(&root.0, config, shared.clone()));
    let mut connection = Connection::start(shared, Some(restarted.0.clone()));
    connection.frame(0, 0, bind.to_string().as_bytes()).await;
    let terminal: Value = serde_json::from_slice(&connection.send(&request).await).unwrap();
    assert_eq!(terminal["result"]["ended"], "host_lost");
    assert_eq!(terminal["result"]["session_ref"], expected_ref.as_str());
    assert_eq!(
        terminal["result"]["applied"],
        normalized["result"]["applied"]
    );
    assert_eq!(
        terminal["result"]["session"],
        serde_json::from_slice::<Value>(&reply).unwrap()["result"]["session"]
    );
    let described = connection.send(br#"{"method":"harness.describe"}"#).await;
    let mut description =
        serde_json::from_slice::<Value>(&described).unwrap()["result"]["sessions"][0].clone();
    description["session"] = json!("session-vector");
    description["native_id"] = json!("ses_vector");
    assert_eq!(description["project_root"], json!(root.0));
    description["project_root"] = json!("/work/project");
    assert_eq!(serde_json::to_vec(&description).unwrap(), SESSION_HOST_LOST);
    connection.stop().await;
}

#[tokio::test]
async fn unscoped_owner_delete_and_terminal_record_invalid_vector() {
    let root = Scratch(scratch::scratch("owner-delete-vectors"));
    let shared = ledger("owner-delete-vectors");
    let live = Stopping(manager(&root.0, fake_config(&root.0), shared.clone()));
    let principal = json!({"kind":"reserved","module_id":"prefrontal-core"});
    let owner =
        json!({"principal":principal,"scope":{"owner":principal,"ref":"worker"}}).to_string();
    shared
        .lock()
        .unwrap()
        .remember_session(&owner, &SessionId("session-vector".into()), &Value::Null)
        .unwrap();
    let mut connection = Connection::start(shared, Some(live.0.clone()));
    let bind = json!({"op":"route.bind","route_channel":3,"epoch":7,"target":{"kind":"management_surface","module_id":MODULE_ID},"identity":{"project_root":"/work/project","harness":"opencode","session":"management"},"principal":principal});
    connection.frame(0, 0, bind.to_string().as_bytes()).await;
    assert!(matches!(
        serde_json::from_slice::<Request>(OWNER_DELETE).unwrap(),
        Request::Delete { .. }
    ));
    assert_eq!(connection.send(OWNER_DELETE).await, DELETE_RECORD_INVALID);
    connection.stop().await;
}

#[test]
fn open_vectors_decode_to_the_agreed_fields_and_reencode_exactly() {
    let opencode = open_params(OPEN_OPENCODE);
    assert_eq!(opencode.harness, OpenHarness::Opencode);
    assert_eq!(opencode.project_root.as_deref(), Some("/work/project"));
    assert_eq!(
        opencode.model,
        Some(OpenModel {
            id: "claude-sonnet-4-5".into(),
            provider: "anthropic".into()
        })
    );
    assert_eq!(opencode.check(), Ok(PathBuf::from("/work/project")));
    assert_eq!(reencode_open(&opencode), OPEN_OPENCODE);

    let pi = open_params(OPEN_PI);
    assert_eq!(pi.harness, OpenHarness::Pi);
    assert_eq!(pi.model, None);
    assert_eq!(pi.check(), Ok(PathBuf::from("/work/project")));
    assert_eq!(reencode_open(&pi), OPEN_PI);

    let pi_empty = open_params(OPEN_PI_NATIVE_EMPTY);
    assert_eq!(pi_empty.harness, OpenHarness::Pi);
    assert_eq!(pi_empty.native_tools.len(), 0);
    assert_eq!(pi_empty.check(), Ok(PathBuf::from("/work/project")));
    let pi_tools = open_params(OPEN_PI_NATIVE_TOOLS);
    assert_eq!(
        pi_tools.check(),
        Err(thalamus_harness_module::management::OpenRefusal::NativeToolsUnsupportedHarness)
    );

    let claude_bytes = br#"{"method":"harness.open","params":{"harness":"claude-code","project_root":"/work/project"}}"#;
    let claude = open_params(claude_bytes);
    assert_eq!(claude.harness, OpenHarness::ClaudeCode);
    assert_eq!(claude.check(), Ok(PathBuf::from("/work/project")));
    assert_eq!(reencode_open(&claude), claude_bytes);

    // The field set stays closed: an unknown field, an unknown harness or a missing harness
    // is a decode error, never a silently ignored field.
    for body in [
        json!({"method":"harness.open","params":{"harness":"opencode","project_root":"/work/project","lane":"v2"}}),
        json!({"method":"harness.open","params":{"harness":"opencode2","project_root":"/work/project"}}),
        json!({"method":"harness.open","params":{"harness":"not-a-harness","project_root":"/work/project"}}),
        json!({"method":"harness.open","params":{"project_root":"/work/project"}}),
        json!({"method":"harness.open","params":{"harness":"opencode","project_root":"/work/project","model":{"id":"m","provider":"p","variant":"x"}}}),
    ] {
        assert!(
            serde_json::from_value::<Request>(body.clone()).is_err(),
            "accepted {body}"
        );
    }
}

/// Each refusal, sent through the module's real frame loop: once with no adapter and once to
/// a configured OpenCode manager on a bound route. Both paths must give the pinned bytes.
#[tokio::test]
async fn open_refusal_vectors_are_the_module_reply_bytes() {
    let root = Scratch(scratch::scratch("vectors-refusals"));
    let cases: [(&[u8], &[u8]); 5] = [
        (OPEN_MISSING_ROOT, REFUSAL_PROJECT_ROOT_MISSING),
        (OPEN_RELATIVE_ROOT, REFUSAL_PROJECT_ROOT_RELATIVE),
        (OPEN_PI, REFUSAL_NO_ADAPTER),
        (OPEN_PI_NATIVE_EMPTY, REFUSAL_NO_ADAPTER),
        (OPEN_PI_NATIVE_TOOLS, REFUSAL_PI_NATIVE_TOOLS),
    ];
    let mut bare = Connection::start(ledger("vectors-bare"), None);
    for (request, reply) in cases {
        assert_eq!(
            bare.send(request).await,
            reply,
            "{}",
            String::from_utf8_lossy(request)
        );
    }
    bare.stop().await;

    // Magic Context's legacy root is also an allowed-root boundary. The root
    // check runs before any host launch, so the launch paths need not exist.
    let mut config = fake_config(&root.0);
    config.magic_context.enabled = true;
    config.allowed_roots.clear();
    config.magic_context.project_root = Some("/configured/project".into());
    // The MC lane only runs through the relay, so the config must enable it. The open is
    // refused before any launch, so the relay never connects to this file.
    config.mc_relay.enabled = true;
    config.mc_relay.connection_file = Some(root.0.join("unused-connection.json"));
    let shared = ledger("vectors-live");
    let live = Stopping(manager(&root.0, config, shared.clone()));
    let mut connection = Connection::start(shared, Some(live.0.clone()));
    connection.bind().await;
    for (request, reply) in cases {
        assert_eq!(connection.send(request).await, reply);
    }
    assert_eq!(
        connection.send(OPEN_OPENCODE).await,
        REFUSAL_PROJECT_ROOT_NOT_ALLOWED
    );
    assert!(
        !root.0.join("hosts").exists(),
        "a refused open launched a host"
    );
    connection.stop().await;
}

/// JSON text cannot carry a non-UTF-8 root: the decoder refuses the whole request frame.
#[tokio::test]
async fn non_utf8_project_root_is_refused_as_an_invalid_request() {
    let mut raw =
        br#"{"method":"harness.open","params":{"harness":"opencode","project_root":"/work/"#
            .to_vec();
    raw.push(0xff);
    raw.extend_from_slice(br#""}}"#);
    let surrogate =
        br#"{"method":"harness.open","params":{"harness":"opencode","project_root":"/work/\ud800"}}"#;
    let mut connection = Connection::start(ledger("vectors-utf8"), None);
    for body in [raw.as_slice(), surrogate.as_slice()] {
        assert!(serde_json::from_slice::<Request>(body).is_err());
        let reply = connection.frame(3, 7, body).await;
        assert_eq!(reply.header.ty, FrameType::Error);
        let error: Value = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(error["code"], "invalid_request", "{error}");
    }
    connection.stop().await;
}

/// Run one delivery through the real ledger and outbox and return each envelope the
/// outbox sent, wrapped as `SubcCoreClient` wraps it for core.
async fn receipt_envelopes(
    label: &str,
    class: DeliveryClass,
    origin: DeliveryOrigin,
    text: &str,
    states: Vec<ReceiptState>,
) -> Vec<Vec<u8>> {
    let ledger = ledger(label);
    let id = DeliveryId(format!("effect-{label}"));
    {
        let mut ledger = ledger.lock().unwrap();
        ledger
            .accept(
                DeliveryRequest {
                    delivery_id: id.clone(),
                    session: SessionId("session-vector".into()),
                    class,
                    origin,
                    text: text.into(),
                    caller: DeliveryCaller::Core,
                    hold_limit: None,
                },
                Timestamp(10),
            )
            .unwrap();
        for (offset, state) in states.into_iter().enumerate() {
            ledger
                .transition(&id, state, Timestamp(11 + offset as u64))
                .unwrap();
        }
    }
    let core = Core::default();
    drain_once(&ledger, &core, &Health::default())
        .await
        .unwrap();
    assert!(ledger
        .lock()
        .unwrap()
        .pending_callbacks()
        .unwrap()
        .is_empty());
    let calls = core.calls.lock().unwrap();
    calls
        .iter()
        .map(|(op, body)| {
            assert_eq!(op, RECEIPT_OP);
            management_envelope(op, body).unwrap()
        })
        .collect()
}
fn assert_receipt_round_trip(envelope: &[u8]) {
    let value: Value = serde_json::from_slice(envelope).unwrap();
    let callback: Callback = serde_json::from_value(value["params"].clone()).unwrap();
    let body = serde_json::to_vec(&callback).unwrap();
    assert_eq!(management_envelope(RECEIPT_OP, &body).unwrap(), envelope);
}

#[tokio::test]
async fn receipt_vectors_are_the_outbox_bytes_for_each_new_outcome() {
    let withdrawn = receipt_envelopes(
        "withdrawn",
        DeliveryClass::Queue,
        DeliveryOrigin::Person,
        "hello",
        vec![
            ReceiptState::HandedToHost,
            ReceiptState::NotSent {
                reason: NotSentReason::WithdrawnByInterrupt,
            },
        ],
    )
    .await;
    assert_eq!(withdrawn, [RECEIPT_WITHDRAWN_BY_INTERRUPT]);

    let host_exited = receipt_envelopes(
        "host-exited",
        DeliveryClass::Steer,
        DeliveryOrigin::Person,
        "hello",
        vec![
            ReceiptState::HandedToHost,
            ReceiptState::OutcomeUnknown,
            ReceiptState::NotSent {
                reason: NotSentReason::HostExitedBeforeLanding,
            },
        ],
    )
    .await;
    // Core first receives the unknown outcome, then this correction for the same effect.
    assert_eq!(host_exited.len(), 2);
    let unknown: Value = serde_json::from_slice(&host_exited[0]).unwrap();
    assert_eq!(
        unknown["params"]["receipt"]["state"]["state"],
        "outcome_unknown"
    );
    assert_eq!(host_exited[1], RECEIPT_HOST_EXITED_BEFORE_LANDING);

    let notice = receipt_envelopes(
        "notice",
        DeliveryClass::Steer,
        DeliveryOrigin::SystemNotice,
        "notice text",
        vec![
            ReceiptState::HandedToHost,
            ReceiptState::Landed {
                via: LandedVia::Native,
                evidence: LandedEvidence::HostHistory {
                    message_id: MessageId("msg_host_entry".into()),
                },
            },
        ],
    )
    .await;
    assert_eq!(notice, [RECEIPT_NOTICE_LANDED_NATIVE]);

    for envelope in [
        RECEIPT_WITHDRAWN_BY_INTERRUPT,
        RECEIPT_HOST_EXITED_BEFORE_LANDING,
        RECEIPT_NOTICE_LANDED_NATIVE,
    ] {
        assert_receipt_round_trip(envelope);
    }
}

#[test]
fn session_description_vectors_round_trip_in_struct_and_sorted_reply_form() {
    for (bytes, quality) in [
        (SESSION_WEAK, Quality::Weak),
        (SESSION_STRONG, Quality::Strong),
    ] {
        let entry: SessionDescription = serde_json::from_slice(bytes).unwrap();
        assert_eq!(entry.turn_end_quality, quality);
        assert_eq!(serde_json::to_vec(&entry).unwrap(), bytes);
        // The describe reply embeds entries in a JSON value, which serializes with sorted
        // keys; round-tripping through a value must still give the vector's exact bytes.
        let value = serde_json::to_value(&entry).unwrap();
        assert_eq!(serde_json::to_vec(&value).unwrap(), bytes);
    }
    let mut extra: Value = serde_json::from_slice(SESSION_WEAK).unwrap();
    extra["unrecognized_field"] = json!("v1");
    assert!(serde_json::from_value::<SessionDescription>(extra).is_err());
}

/// The live describe reply carries an opened session in exactly the pinned entry shape;
/// only the host-chosen session and native ids differ from the vector.
#[tokio::test]
async fn live_describe_reports_each_session_in_the_pinned_shape() {
    let root = Scratch(scratch::scratch("vectors-describe"));
    let ledger = ledger("vectors-describe-ledger");
    let live = Stopping(manager(&root.0, fake_config(&root.0), ledger.clone()));
    let mut connection = Connection::start(ledger, Some(live.0.clone()));
    connection.bind().await;
    let mut opened: Value = serde_json::from_slice(
        &connection
            .send(&request_at_project(OPEN_OPENCODE, &root.0))
            .await,
    )
    .unwrap();
    assert_eq!(opened["result"]["ok"], true, "{opened}");
    let session: SessionHandle =
        serde_json::from_value(opened["result"]["session"].clone()).unwrap();
    assert_eq!(
        opened["result"]["session_ref"],
        thalamus_harness::session_events::SessionRef::of(
            thalamus_harness::session_events::Harness::Opencode,
            &root.0.to_string_lossy(),
            &session.native_id.0
        )
        .as_str()
    );
    opened["result"]["session_ref"] = json!("0123456789abcdef0123456789abcdef");
    opened["result"]["session"]["id"] = json!("session-vector");
    opened["result"]["session"]["native_id"] = json!("ses_vector");
    opened["result"]["session"]["host"]["id"] = json!("host-vector");
    assert_eq!(serde_json::to_vec(&opened).unwrap(), REPLY_NATIVE_ABSENT);
    // Reopening for the same caller with a different root is refused, pointing at the
    // already-open session as the root it differs from.
    let other = root.0.join("other");
    std::fs::create_dir(&other).unwrap();
    let other_root = json!({"method":"harness.open","params":{"harness":"opencode","project_root":other,"model":{"id":"claude-sonnet-4-5","provider":"anthropic"}}});
    assert_eq!(
        connection.send(other_root.to_string().as_bytes()).await,
        br#"{"result":{"differs_from":"open_session","error":"project_root_mismatch","ok":false}}"#
    );
    let described: Value =
        serde_json::from_slice(&connection.send(br#"{"method":"harness.describe"}"#).await)
            .unwrap();
    let sessions = described["result"]["sessions"].as_array().unwrap();
    assert_eq!(sessions.len(), 1, "{described}");
    let mut expected: SessionDescription = serde_json::from_slice(SESSION_WEAK).unwrap();
    expected.session = session.id;
    expected.native_id = session.native_id;
    expected.project_root = Some(root.0.to_string_lossy().into_owned());
    assert_eq!(
        serde_json::to_vec(&sessions[0]).unwrap(),
        serde_json::to_vec(&expected).unwrap()
    );
    connection.stop().await;
}

#[tokio::test]
async fn host_ignoring_project_root_returns_the_pinned_named_refusal() {
    const REFUSAL: &[u8] = br#"{"result":{"error":"project_root_not_applied","ok":false}}"#;
    let root = Scratch(scratch::scratch("vector-root-not-applied"));
    let executable = root.0.join("opencode2");
    mod executable_fixture {
        include!("fixtures/executable.rs");
    }
    executable_fixture::write_fixture_executable(
        &executable,
        include_str!("fixtures/fake_opencode2.py"),
        || {},
    );
    std::fs::write(root.0.join("options.json"), r#"{"omit_root":true}"#).unwrap();
    let plugin = root.0.join("plugin");
    scratch::create_private_dir_all(&plugin).unwrap();
    std::fs::write(
        plugin.join("server.mjs"),
        "export default {id:'thalamus',setup(){}}",
    )
    .unwrap();
    let mut config = fake_config(&root.0);
    config.executable = executable;
    config.plugin = plugin;
    std::fs::write(root.0.join("options.json"), r#"{"omit_root":true}"#).unwrap();
    let shared = ledger("vector-root-not-applied-ledger");
    let live = Stopping(manager(&root.0, config, shared.clone()));
    let mut connection = Connection::start(shared, Some(live.0.clone()));
    connection.bind().await;
    assert_eq!(
        connection
            .send(&request_at_project(OPEN_OPENCODE, &root.0))
            .await,
        REFUSAL,
        "host ignored root without its named refusal"
    );
    connection.stop().await;
}

async fn native_vector_reply(request: &[u8], providers: native_catalog::Providers) -> Vec<u8> {
    use thalamus_harness_module::native_tools::Lane;
    let params = open_params(request);
    let scope = serde_json::from_value(
        json!({"owner":"reserved:prefrontal-core","ref":"vector","epoch":1}),
    )
    .unwrap();
    let result = match Lane::freeze(
        Arc::new(providers),
        ledger("native-vectors"),
        scope,
        &params.native_tools,
    )
    .await
    {
        Ok(lane) => thalamus_harness_module::management::open_reply(
            vector_session(),
            lane.registrations().to_vec(),
            false,
            lane.unreachable().to_vec(),
            "0123456789abcdef0123456789abcdef",
        ),
        Err(error) => error.reply(),
    };
    serde_json::to_vec(&json!({"result":result})).unwrap()
}
fn vector_session() -> SessionHandle {
    SessionHandle {
        id: SessionId("session-vector".into()),
        native_id: NativeSessionId("ses_vector".into()),
        host: HostHandle {
            id: HostId("host-vector".into()),
            harness: HarnessIdentity::Opencode,
        },
    }
}

#[test]
fn native_execution_route_stamp_vectors_use_native_id_and_scope() {
    let identity = subc_client_rs::ConsumerIdentity {
        module_id: MODULE_ID.into(),
        launch_nonce: "test-nonce".into(),
    };
    let scope = serde_json::from_value(json!({
        "owner":"reserved:prefrontal-core",
        "ref":"vector",
        "epoch":1
    }))
    .unwrap();
    let body = thalamus_harness_module::native_tools::route_open_body(
        Path::new("/work/project"),
        "aft",
        Some("ses_vector"),
        Some(&scope),
        identity,
    )
    .unwrap();
    assert_eq!(serde_json::to_vec(&body).unwrap(), EXECUTION_ROUTE_STAMP);
}

#[tokio::test]
async fn native_selection_vectors_are_frozen_catalog_and_open_reply_bytes() {
    for (request, reply) in [
        (OPEN_OPENCODE, REPLY_NATIVE_ABSENT),
        (OPEN_NATIVE_EMPTY, REPLY_NATIVE_ABSENT),
        (OPEN_NATIVE_NAMES, REPLY_NATIVE_NAMES),
        (OPEN_NATIVE_ALL, REPLY_NATIVE_ALL),
        (OPEN_NATIVE_DEFAULT_ALLOW, REPLY_NATIVE_DEFAULT_ALLOW),
        (OPEN_NATIVE_ZERO, REPLY_NATIVE_ZERO),
        (OPEN_NATIVE_UNKNOWN_PRESET, REFUSAL_NATIVE_PRESET),
    ] {
        assert_eq!(
            native_vector_reply(request, native_catalog::Providers::default()).await,
            reply,
            "{}",
            String::from_utf8_lossy(request)
        );
    }
    let disabled = thalamus_harness_module::management::open_reply(
        vector_session(),
        vec![],
        true,
        vec![],
        "0123456789abcdef0123456789abcdef",
    );
    assert_eq!(
        serde_json::to_vec(&json!({"result":disabled})).unwrap(),
        REPLY_NATIVE_DISABLED
    );
    for request in [OPEN_NATIVE_NAMES, OPEN_NATIVE_ALL, OPEN_NATIVE_ZERO] {
        assert_eq!(reencode_open(&open_params(request)), request);
    }
    for entry in [
        json!({"capabilities":["code.read/v1"],"allow":"some"}),
        json!({"capability":"code.read/v1","allow":"all"}),
        json!({"capabilities":["code.read/v1"],"params":[],"allow":"all"}),
        json!({"capabilities":["code.read/v1"],"unknown":true}),
    ] {
        let mut request: Value = serde_json::from_slice(OPEN_NATIVE_ALL).unwrap();
        request["params"]["native_tools"] = json!([entry]);
        assert!(serde_json::from_value::<Request>(request).is_err());
    }
}

#[tokio::test]
async fn preset_scoped_native_entry_resolves_and_reuses_its_catalog_vector() {
    let mut providers = native_catalog::Providers::default();
    let mut default = native_catalog::catalog();
    default["tools"] = json!([]);
    providers.catalogs.insert("aft".into(), default);
    let mut worker = native_catalog::catalog();
    worker["tools"] = json!([worker["tools"][0].clone()]);
    worker["tools"][0]["name"] = json!("ask");
    worker["tools"][0]["capabilities"] = json!(["helper.ask/v1"]);
    providers
        .preset_catalogs
        .insert(("aft".into(), "worker".into()), worker);
    let requests = providers.requests.clone();
    assert_eq!(
        native_vector_reply(OPEN_NATIVE_PRESET_SCOPED, providers).await,
        REPLY_NATIVE_PRESET_SCOPED
    );
    let requests = requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(
        requests[0].1["arguments"],
        json!({"preset":"worker","params":{"scope":"project"}})
    );
}

#[tokio::test]
async fn native_resolution_refusal_vectors_name_unserved_ambiguous_spanning_and_colliding_providers(
) {
    let mut none = native_catalog::Providers::default();
    none.catalogs.clear();
    assert_eq!(
        native_vector_reply(OPEN_NATIVE_DEFAULT_ALLOW, none).await,
        REFUSAL_NATIVE_UNSERVED
    );
    let mut ambiguous = native_catalog::Providers::default();
    ambiguous
        .catalogs
        .insert("repository".into(), native_catalog::catalog());
    assert_eq!(
        native_vector_reply(OPEN_NATIVE_DEFAULT_ALLOW, ambiguous).await,
        REFUSAL_NATIVE_AMBIGUOUS
    );
    for (request, reply) in [
        (OPEN_NATIVE_SPANS, REFUSAL_NATIVE_SPANS),
        (OPEN_NATIVE_COLLISION, REFUSAL_NATIVE_COLLISION),
    ] {
        let mut providers = native_catalog::Providers::default();
        let mut catalog = native_catalog::catalog();
        catalog["tools"] = json!([catalog["tools"][0].clone()]);
        catalog["tools"][0]["capabilities"] = json!(["repository.read/v1"]);
        providers.catalogs.insert("repository".into(), catalog);
        assert_eq!(native_vector_reply(request, providers).await, reply);
    }
}

#[tokio::test]
async fn native_scope_unreachable_reply_vectors_skip_denied_providers() {
    use thalamus_harness_module::native_tools::Outcome;
    let denied = || Outcome::ProviderError {
        code: "scope_not_carrier".into(),
        message: "target is outside the carrier grant".into(),
        detail: Value::Null,
    };
    let mut providers = native_catalog::Providers::default();
    providers
        .catalogs
        .insert("restricted".into(), native_catalog::catalog());
    providers.open_errors.insert("restricted".into(), denied());
    providers
        .catalogs
        .insert(MODULE_ID.into(), native_catalog::catalog());
    providers.open_errors.insert(MODULE_ID.into(), denied());
    assert_eq!(
        native_vector_reply(OPEN_NATIVE_DEFAULT_ALLOW, providers).await,
        REPLY_NATIVE_UNREACHABLE
    );
    let mut providers = native_catalog::Providers::default();
    providers.open_errors.insert("aft".into(), denied());
    assert_eq!(
        native_vector_reply(OPEN_NATIVE_DEFAULT_ALLOW, providers).await,
        REFUSAL_NATIVE_SCOPE_UNSERVED
    );
}

const DELETE: &[u8] = br#"{"method":"harness.delete","params":{"session":"session-vector"}}"#;
const DELETE_OK: &[u8] = br#"{"result":{"ok":true,"session":"session-vector","steps":[{"result":"not_applicable","step":"mc_state"},{"result":"deleted","step":"host_history"},{"result":"deleted","step":"module_record"}]}}"#;
const DELETE_REPEAT: &[u8] = br#"{"result":{"ok":true,"session":"session-vector","steps":[{"result":"already_gone","step":"mc_state"},{"result":"already_gone","step":"host_history"},{"result":"already_gone","step":"module_record"}]}}"#;
const DELETE_MC_FAILED: &[u8] = br#"{"result":{"ok":false,"session":"session-vector","steps":[{"code":"mc_delete_failed","result":"failed","step":"mc_state"},{"result":"not_attempted","step":"host_history"},{"result":"not_attempted","step":"module_record"}]}}"#;
const DELETE_UNKNOWN: &[u8] = br#"{"result":{"error":"not_admitted","ok":false}}"#;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delete_request_and_step_replies_are_the_module_frame_bytes() {
    let decoded: Request = serde_json::from_slice(DELETE).unwrap();
    let Request::Delete { params } = decoded else {
        panic!("not delete")
    };
    assert_eq!(params.session.0, "session-vector");
    assert_eq!(
        serde_json::to_vec(&json!({"method":"harness.delete","params":{"session":params.session}}))
            .unwrap(),
        DELETE
    );
    for mc_active in [false, true] {
        let root = Scratch(scratch::scratch("delete-wire"));
        let ledger = ledger("delete-wire");
        let manager = manager(&root.0, fake_config(&root.0), ledger.clone());
        let _stopping = Stopping(manager.clone());
        let mut connection = Connection::start(ledger.clone(), Some(manager));
        connection.bind().await;
        assert_eq!(connection.send(DELETE).await, DELETE_UNKNOWN);
        let path = root.0.join("pi-sessions").join("launch-vector");
        std::fs::create_dir_all(&path).unwrap();
        std::fs::write(
            path.join("journal.jsonl"),
            "{\"type\":\"session\",\"id\":\"pi-vector\"}\n",
        )
        .unwrap();
        let owner = "route:3:7".to_owned();
        ledger.lock().unwrap().remember_session(&owner, &SessionId("session-vector".into()), &json!({
            "session":{"id":"session-vector","native_id":"pi-vector","host":{"id":"launch-vector","harness":"pi"}},
            "project_root":root.0,"scope":null,"lane":"pi","mc_active":mc_active,"path":path
        })).unwrap();
        let reply = connection.send(DELETE).await;
        assert_eq!(
            reply,
            if mc_active {
                DELETE_MC_FAILED
            } else {
                DELETE_OK
            }
        );
        assert_eq!(
            connection.send(DELETE).await,
            if mc_active {
                DELETE_MC_FAILED
            } else {
                DELETE_REPEAT
            }
        );
        assert_eq!(path.join("journal.jsonl").exists(), mc_active);
        connection.stop().await;
    }
}

const READ: &[u8] = br#"{"method":"harness.read","params":{"session":"session-vector","cursor":"opaque","limit":25}}"#;
const STATUS: &[u8] = br#"{"method":"harness.status","params":{"session":"session-vector"}}"#;
const READ_REPLY: &[u8] = br#"{"result":{"entries":[{"role":"assistant","text":"done\n","usage":{"input":0,"output":2}},{"role":"tool","text":"ok","tool":{"arguments":"{ \"z\":1, \"a\":2 }","arguments_source":"host_history","name":"bash","status":"completed"}}],"next_cursor":"opaque","ok":true,"reset":false}}"#;
const STATUS_REPLY: &[u8] = br#"{"result":{"last_turn":{"ended_at_ms":42,"outcome":"succeeded"},"ok":true,"result_text":"done\n","session":"session-vector","session_ref":"0123456789abcdef0123456789abcdef","state":"busy","usage_total":{"input":0,"output":2}}}"#;
#[test]
fn read_status_vectors_pin_requests_replies_and_query_manifest() {
    use thalamus_harness::read_surface::*;
    let Request::Read { params } = serde_json::from_slice(READ).unwrap() else {
        panic!("not read")
    };
    assert_eq!(params.session.0, "session-vector");
    assert_eq!(params.cursor.as_deref(), Some("opaque"));
    assert_eq!(params.limit, 25);
    let Request::Status { params } = serde_json::from_slice(STATUS).unwrap() else {
        panic!("not status")
    };
    assert_eq!(params.session.0, "session-vector");
    for bytes in [READ, STATUS] {
        let mut value: Value = serde_json::from_slice(bytes).unwrap();
        value["params"]["caller"] = "forged".into();
        assert!(serde_json::from_value::<Request>(value).is_err());
    }
    let usage = Usage {
        input: 0,
        output: 2,
        cache_read: None,
        cache_write: None,
    };
    let page = Page {
        entries: vec![
            Entry {
                role: Role::Assistant,
                text: "done\n".into(),
                tool: None,
                usage: Some(usage.clone()),
            },
            Entry {
                role: Role::Tool,
                text: "ok".into(),
                tool: Some(Tool::new(
                    "bash".into(),
                    ToolStatus::Completed,
                    "{ \"z\":1, \"a\":2 }",
                )),
                usage: None,
            },
        ],
        next_cursor: Some("opaque".into()),
        reset: false,
    };
    let reply = thalamus_harness_module::management::read_reply(page).unwrap();
    assert_eq!(
        serde_json::to_vec(&json!({"result":reply})).unwrap(),
        READ_REPLY
    );
    let status = thalamus_harness_module::management::status_reply(
        &params.session,
        "0123456789abcdef0123456789abcdef",
        thalamus_harness::read_surface::Status {
            state: State::Busy,
            ended_reason: None,
            last_turn: Some(LastTurn {
                outcome: TurnOutcome::Succeeded,
                ended_at_ms: 42,
            }),
            usage_total: Some(usage),
            todos: None,
            result_text: Some("done\n".into()),
        },
    )
    .unwrap();
    assert_eq!(
        serde_json::to_vec(&json!({"result":status})).unwrap(),
        STATUS_REPLY
    );
    let manifest = serde_json::to_value(wire::manifest(None)).unwrap();
    let management = manifest["provides"]
        .as_array()
        .unwrap()
        .iter()
        .find(|role| role["role"] == "management_surface")
        .unwrap();
    for name in ["harness.read", "harness.status"] {
        assert!(
            management["operations"]
                .as_array()
                .unwrap()
                .iter()
                .any(|op| op["name"] == name && op["kind"] == "query"),
            "missing query {name}"
        );
    }
}

#[tokio::test]
async fn another_caller_cannot_read_or_status_a_session() {
    use thalamus_harness::read_surface::ReadError;
    let root = Scratch(scratch::scratch("read-owner"));
    let shared = ledger("read-owner");
    let manager = manager(&root.0, fake_config(&root.0), shared);
    let session = manager.open("read-owner", None, false).await.unwrap();
    assert!(tokio::time::timeout(
        Duration::from_secs(10),
        manager.read("read-owner", &session.id, None, 20)
    )
    .await
    .expect("read deadlocked")
    .is_ok());
    assert_eq!(
        manager.read("other", &session.id, None, 20).await,
        Err(ReadError::NotAdmitted)
    );
    assert_eq!(
        manager
            .read("other", &SessionId("unknown".into()), None, 20)
            .await,
        Err(ReadError::NotAdmitted)
    );
    assert_eq!(
        manager.status("other", &session.id).await,
        Err(ReadError::NotAdmitted)
    );
    assert_eq!(
        manager.status("other", &SessionId("unknown".into())).await,
        Err(ReadError::NotAdmitted)
    );
    manager.shutdown().await;
}
