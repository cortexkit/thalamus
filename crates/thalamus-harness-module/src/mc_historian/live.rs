//! Runs OpenCode 1.18.35 with isolated state and a loopback fake model provider;
//! the real bridge HTTP requests never use operator sessions or provider quota.
use super::*;
use crate::mc_relay::{Failure, Provider, Reply, Route};
use std::io::Write;
use std::sync::Mutex as StdMutex;

#[derive(Default)]
struct Mc {
    native: StdMutex<String>,
    seen: StdMutex<Vec<Value>>,
    completed: tokio::sync::Notify,
}
struct McProvider(Arc<Mc>);
#[async_trait]
impl Provider for McProvider {
    async fn open(
        &self,
        _: &crate::management::SessionScope,
        _: &std::path::Path,
        harness: &str,
        native: &str,
    ) -> Result<Arc<dyn Route>, Failure> {
        assert_eq!(harness, "opencode");
        *self.0.native.lock().unwrap() = native.into();
        Ok(self.0.clone())
    }
}
#[async_trait]
impl Route for Mc {
    async fn request(&self, bytes: Vec<u8>) -> Result<Reply, Failure> {
        let request: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(request["v"], 1);
        let mut seen = self.seen.lock().unwrap();
        let response = match request["method"].as_str().unwrap() {
            "historian.pending" => {
                let runs = if seen.iter().any(|r| r["method"] == "historian.claim") {
                    vec![]
                } else {
                    vec![
                        json!({"run_id":"live-run","session_id":*self.native.lock().unwrap(),"deadline_ms":crate::now().0+60_000,"prompt_bytes_len":31,"chunk_fingerprint":"live"}),
                    ]
                };
                json!({"ok":true,"runs":runs})
            }
            "historian.claim" => {
                json!({"ok":true,"run_id":"live-run","session_id":*self.native.lock().unwrap(),"attempt":1,"token":"live-attempt-token","prompt":{"system":"Historian system","user":"HIDDEN_HISTORIAN_LIVE_PROMPT"},"model_chain":["probe/probe"],"await_budget_ms":60_000,"historian_timeout_ms":30_000,"claim_deadline_ms":crate::now().0+60_000,"heartbeat_interval_ms":1000})
            }
            "historian.heartbeat" => {
                json!({"ok":true,"claim_deadline_ms":crate::now().0+60_000,"heartbeat_interval_ms":1000})
            }
            "historian.complete" => {
                self.completed.notify_one();
                json!({"ok":true,"accepted":true,"publish":"immediate"})
            }
            method => panic!("unexpected MC method {method}"),
        };
        seen.push(request);
        Ok(Reply::Answer(serde_json::to_vec(&response).unwrap()))
    }
    fn close(&self) {}
}

fn private_http(
    base: &str,
    password: &str,
    root: &std::path::Path,
    method: &str,
    path: &str,
    body: Value,
) -> Value {
    assert!(!base.ends_with(":9999"), "refusing operator port");
    let mut child = Command::new("python3").args(["-c", r#"
import sys,json,urllib.request,base64
x=json.load(sys.stdin)
headers={'Content-Type':'application/json','x-opencode-directory':x['root']}
if x['password']: headers['Authorization']='Basic '+base64.b64encode(('opencode:'+x['password']).encode()).decode()
req=urllib.request.Request(x['base']+x['path'],data=json.dumps(x['body']).encode() if x['method']!='GET' else None,headers=headers,method=x['method'])
with urllib.request.urlopen(req,timeout=15) as r: print(r.read().decode())
"#]).stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped()).spawn().unwrap();
    child.stdin.take().unwrap().write_all(serde_json::to_string(&json!({"base":base,"password":password,"root":root,"method":method,"path":path,"body":body})).unwrap().as_bytes()).unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires THALAMUS_OPENCODE_BIN pinned to 1.18.35 and python3; private host and fake provider only"]
async fn real_opencode_historian_claim() {
    let executable = PathBuf::from(
        std::env::var_os("THALAMUS_OPENCODE_BIN")
            .expect("set THALAMUS_OPENCODE_BIN to OpenCode 1.18.35"),
    );
    assert_eq!(
        String::from_utf8(
            Command::new(&executable)
                .arg("--version")
                .output()
                .unwrap()
                .stdout
        )
        .unwrap()
        .trim(),
        "1.18.35"
    );
    let root = Scratch(scratch::scratch("real-historian"));
    let (store, _) = open(&root.0.join("ledger.db"));
    let (_provider, port) = provider();
    assert_ne!(port, 9999);
    let health = Arc::new(Health::default());
    let bridge = Bridge::with_historian(
        health,
        &Default::default(),
        &Default::default(),
        None,
        Some(crate::mc_historian::Journal::open(store).unwrap()),
    )
    .unwrap();
    let host_runner = root.0.join("host-runner.mjs");
    // A stand-in for Magic Context's bridge adapter. The plugin refuses an adapter that lacks
    // any method the pinned host-runner provides, so the stub carries all of them.
    fs::write(&host_runner, "export const createBridgeAdapter = async () => ({run:async x=>({messages:x.messages,kind:'ordinary'}),isFallbackAdmissible:()=>({admissible:false}),recordProviderUsage(){},recordHostFact:async()=>{},receipt:async()=>{},advanceNativeMarker:async()=>({advanced:false}),onOutcome(){},onSessionDeleted(){},dispose(){}});").unwrap();
    let mc = host::MagicContextLaunch {
        host_runner,
        project_root: root.0.clone(),
        storage_dir: root.0.join("mc"),
        config_path: root.0.join("mc.json"),
        connection_file: root.0.join("subc.json"),
    };
    let launch = bridge.launch_with_magic_context(Some(mc.clone())).unwrap();
    let fake = Arc::new(Mc::default());
    let relay = crate::mc_relay::Relay::new(Some(Arc::new(McProvider(fake.clone()))), 32);
    let scope: crate::management::SessionScope = serde_json::from_value(
        json!({"owner":{"kind":"reserved","module_id":"thalamus-harness"},"ref":"live","epoch":1}),
    )
    .unwrap();
    launch.ui_scope(Some(scope.clone()), root.0.clone(), "opencode".into());
    launch.relay_scope(relay.session(Some(scope), root.0.clone(), "opencode".into()));
    let plugin =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../opencode-plugin/thalamus/index.mjs");
    let config = real_config(executable.clone(), plugin.clone(), port);
    let mut host = host::start_managed(
        host::HostConfig {
            executable,
            state_dir: root.0.join("host"),
            inventory_dir: root.0.join("hosts"),
        },
        host::BridgeLaunch {
            plugin,
            url: bridge.url.clone(),
            token: launch.token.clone(),
            providers: config.providers,
            magic_context: Some(mc),
            native_tools: false,
            mc_ui: false,
            mc_dreamer: false,
            disabled_builtins: vec![],
            system: None,
            own_compaction: false,
        },
    )
    .await
    .unwrap();
    let endpoint = host.endpoint().clone();
    let parent = private_http(
        &endpoint.base_url,
        &endpoint.password,
        &root.0,
        "POST",
        "/session",
        json!({"title":"Historian parent"}),
    );
    tokio::time::timeout(Duration::from_secs(60), fake.completed.notified())
        .await
        .unwrap_or_else(|_| {
            panic!(
                "historian did not complete; MC calls: {:?}; host log: {}",
                fake.seen.lock().unwrap(),
                fs::read_to_string(host.log_path().unwrap()).unwrap_or_default()
            )
        });
    let report = fake
        .seen
        .lock()
        .unwrap()
        .iter()
        .find(|r| r["method"] == "historian.complete")
        .cloned()
        .unwrap();
    assert_eq!(report["token"], "live-attempt-token");
    assert_eq!(report["output"]["text"], "PROBE_DONE");
    assert_eq!(report["invocations"][0]["input_tokens"], 1);
    assert_eq!(report["invocations"][0]["output_tokens"], 1);
    let capture = provider_report(port).await;
    assert_eq!(capture["requests"], 1);
    assert!(capture["captures"][0]["body"]["messages"]
        .to_string()
        .contains("HIDDEN_HISTORIAN_LIVE_PROMPT"));
    assert!(capture["captures"][0]["body"]["tools"]
        .as_array()
        .is_none_or(Vec::is_empty));
    let history = private_http(
        &endpoint.base_url,
        &endpoint.password,
        &root.0,
        "GET",
        &format!("/session/{}/message", parent["id"].as_str().unwrap()),
        Value::Null,
    );
    assert!(!history.to_string().contains("PROBE_DONE"));
    let children = private_http(
        &endpoint.base_url,
        &endpoint.password,
        &root.0,
        "GET",
        "/session",
        Value::Null,
    );
    assert!(
        !children.to_string().contains("thalamus-historian:"),
        "child was not retired"
    );
    bridge.revoke(&launch);
    host.shutdown().await.unwrap();
}
