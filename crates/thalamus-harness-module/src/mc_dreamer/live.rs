//! Runs a dream attempt in OpenCode 1.18.35 with isolated state, a loopback fake
//! model provider and a fake Magic Context; the real bridge HTTP requests never
//! use operator sessions or provider quota.
use super::*;
use crate::mc_relay::{Failure, Provider, Reply, Route};
use std::io::Write;
use std::sync::Mutex as StdMutex;

#[derive(Default)]
struct Mc {
    native: StdMutex<String>,
    root: StdMutex<String>,
    seen: StdMutex<Vec<Value>>,
    stopped: StdMutex<bool>,
    cleaned: tokio::sync::Notify,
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
        let native = self.native.lock().unwrap().clone();
        let mut seen = self.seen.lock().unwrap();
        let now = crate::now().0 as i64;
        let method = request["method"].as_str().unwrap();
        if ![
            "dream.ownership",
            "dream.child.pending",
            "dream.child.claim",
        ]
        .contains(&method)
        {
            assert_eq!(request["token"], "live-dream-token");
            assert_eq!(request["child_id"], "dream-live");
        }
        let stopped = *self.stopped.lock().unwrap();
        let control = json!({"ok":true,"start":!stopped,"stop":stopped,"retire":stopped,"claim_deadline_ms":now + 15_000,"heartbeat_interval_ms":5000});
        let response = match method {
            "dream.ownership" => {
                let declared = !request["claimant"].is_null();
                json!({"ok":true,"v":1,"activated":true,"runner":{"kind":"host","source":"default_for_harness"},
                    "claimant_declared":declared,"published":if declared { json!(["curate"]) } else { json!([]) },"withheld":[]})
            }
            "dream.child.pending" => {
                let entries = if seen.iter().any(|r| r["method"] == "dream.child.claim") {
                    vec![]
                } else {
                    vec![json!({"entry_id":"live-entry","deadline_ms":now + 60_000})]
                };
                json!({"ok":true,"entries":entries})
            }
            "dream.child.claim" => {
                let scope =
                    json!({"project":*self.root.lock().unwrap(),"session":native,"generation":1});
                json!({"ok":true,"entry_id":"live-entry","token":"live-dream-token",
                    "descriptor":{"scope":scope,"invocation":"live","task":"curate",
                        "task_lease":{"scope":scope,"invocation":"live","expires_at_ms":now + 120_000},
                        "domain":{"key":"dreaming","holder":"live","generation":1,"expires_at_ms":now + 120_000},
                        "parent_session_id":native,"child_id":"dream-live","directory":*self.root.lock().unwrap(),
                        "agent":"curator","allowed_tools":["ctx_memory"],"max_steps":4,
                        "model":{"model":"probe/probe","qualifier":null},"system":"Dreamer system",
                        "prompt":"HIDDEN_DREAMER_LIVE_PROMPT","deadline_ms":now + 60_000,"token_budget":100_000},
                    "control":{"ok":true,"start":false,"stop":false,"retire":false,"claim_deadline_ms":now + 15_000,"heartbeat_interval_ms":5000}})
            }
            "dream.child.opened" | "dream.child.heartbeat" => control,
            "dream.child.event" => {
                if request["event"]["kind"] == "complete" {
                    *self.stopped.lock().unwrap() = true;
                }
                if request["event"]["kind"] == "usage" {
                    json!({"ok":true,"budget_action":"continue"})
                } else {
                    json!({"ok":true})
                }
            }
            "dream.child.tool" => {
                json!({"ok":true,"output":{"effect":"applied"},"receipt":null})
            }
            "dream.child.cleanup" => {
                self.cleaned.notify_one();
                json!({"ok":true})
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
) -> Value {
    assert!(!base.ends_with(":9999"), "refusing operator port");
    let mut child = Command::new("python3").args(["-c", r#"
import sys,json,urllib.request,base64
x=json.load(sys.stdin)
headers={'Content-Type':'application/json','x-opencode-directory':x['root']}
if x['password']: headers['Authorization']='Basic '+base64.b64encode(('opencode:'+x['password']).encode()).decode()
body=json.dumps({'title':'Dreamer parent'}).encode() if x['method']!='GET' else None
req=urllib.request.Request(x['base']+x['path'],data=body,headers=headers,method=x['method'])
with urllib.request.urlopen(req,timeout=15) as r: print(r.read().decode())
"#]).stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped()).spawn().unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(
            serde_json::to_string(
                &json!({"base":base,"password":password,"root":root,"method":method,"path":path}),
            )
            .unwrap()
            .as_bytes(),
        )
        .unwrap();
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
async fn real_opencode_dreamer_claim() {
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
    let root = Scratch(scratch::scratch("real-dreamer"));
    let root_path = root.0.canonicalize().unwrap();
    let (store, _) = open(&root.0.join("ledger.db"));
    let (_provider, port) = provider();
    assert_ne!(port, 9999);
    let health = Arc::new(Health::default());
    let bridge = Bridge::with_claimants(
        health,
        &Default::default(),
        &Default::default(),
        None,
        None,
        Some(crate::mc_dreamer::Journal::open(store).unwrap()),
    )
    .unwrap();
    let host_runner = root.0.join("host-runner.mjs");
    // A stand-in for Magic Context's bridge adapter. The plugin refuses an adapter that lacks
    // any method the pinned host-runner provides, so the stub carries all of them.
    fs::write(&host_runner, "export const createBridgeAdapter = async () => ({run:async x=>({messages:x.messages,kind:'ordinary'}),isFallbackAdmissible:()=>({admissible:false}),recordProviderUsage(){},recordHostFact:async()=>{},receipt:async()=>{},advanceNativeMarker:async()=>({advanced:false}),onOutcome(){},onSessionDeleted(){},dispose(){}});").unwrap();
    let mc = host::MagicContextLaunch {
        host_runner,
        project_root: root_path.clone(),
        storage_dir: root.0.join("mc"),
        config_path: root.0.join("mc.json"),
        connection_file: root.0.join("subc.json"),
    };
    let launch = bridge.launch_with_magic_context(Some(mc.clone())).unwrap();
    let fake = Arc::new(Mc::default());
    *fake.root.lock().unwrap() = root_path.to_string_lossy().into_owned();
    let relay = crate::mc_relay::Relay::new(Some(Arc::new(McProvider(fake.clone()))), 32);
    let scope: crate::management::SessionScope = serde_json::from_value(
        json!({"owner":{"kind":"reserved","module_id":"thalamus-harness"},"ref":"live","epoch":1}),
    )
    .unwrap();
    launch.ui_scope(Some(scope.clone()), root_path.clone(), "opencode".into());
    launch.relay_scope(relay.session(Some(scope), root_path.clone(), "opencode".into()));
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
            mc_dreamer: true,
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
        &root_path,
        "POST",
        "/session",
    );
    tokio::time::timeout(Duration::from_secs(60), fake.cleaned.notified())
        .await
        .unwrap_or_else(|_| {
            panic!(
                "dream attempt was not cleaned up; MC calls: {:?}; host log: {}",
                fake.seen.lock().unwrap(),
                fs::read_to_string(host.log_path().unwrap()).unwrap_or_default()
            )
        });
    let seen = fake.seen.lock().unwrap().clone();
    assert_eq!(
        seen[0]["method"], "dream.ownership",
        "polled before declaring ownership"
    );
    let events: Vec<_> = seen
        .iter()
        .filter(|r| r["method"] == "dream.child.event")
        .map(|r| r["event"].clone())
        .collect();
    assert!(
        events.iter().any(|e| e["kind"] == "step"),
        "no step was admitted before the model call: {events:?}"
    );
    let complete = events.iter().find(|e| e["kind"] == "complete").unwrap();
    assert_eq!(complete["text"], "PROBE_DONE");
    assert!(seen
        .iter()
        .any(|r| r["method"] == "dream.child.cleanup" && r["retired"] == true));
    let capture = provider_report(port).await;
    let request = capture["captures"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| {
            c["body"]["messages"]
                .to_string()
                .contains("HIDDEN_DREAMER_LIVE_PROMPT")
        })
        .expect("the dream prompt never reached the model")
        .clone();
    // The hidden child is offered exactly the descriptor's MC tool.
    let tools: Vec<_> = request["body"]["tools"]
        .as_array()
        .cloned()
        .unwrap_or_default()
        .iter()
        .map(|t| {
            t["function"]["name"]
                .as_str()
                .unwrap_or_default()
                .to_owned()
        })
        .collect();
    assert_eq!(tools, ["ctx_memory"]);
    let history = private_http(
        &endpoint.base_url,
        &endpoint.password,
        &root_path,
        "GET",
        &format!("/session/{}/message", parent["id"].as_str().unwrap()),
    );
    assert!(!history.to_string().contains("PROBE_DONE"));
    assert!(!history.to_string().contains("HIDDEN_DREAMER_LIVE_PROMPT"));
    let sessions = private_http(
        &endpoint.base_url,
        &endpoint.password,
        &root_path,
        "GET",
        "/session",
    );
    assert!(
        !sessions.to_string().contains("thalamus-dreamer:"),
        "child was not retired"
    );
    bridge.revoke(&launch);
    host.shutdown().await.unwrap();
}
