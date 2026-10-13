use super::*;
use crate::{
    management::{dispatch_live, Request},
    tests::{
        open,
        scratch::{create_private_dir_all, scratch},
    },
};
use std::{fs, path::Path};
use thalamus_harness::ledger::ReceiptState;

struct Core;
#[async_trait]
impl CoreClient for Core {
    async fn call(&self, _: &str, _: Vec<u8>) -> Result<Vec<u8>, core_client::CoreError> {
        Ok(br#"{"current":true}"#.to_vec())
    }
}
struct Fixture {
    root: PathBuf,
    project: PathBuf,
    manager: crate::opencode::Manager,
    ledger: SharedLedger,
}
impl Fixture {
    fn new() -> Self {
        let root = scratch("claude-module").canonicalize().unwrap();
        let project = root.join("project");
        create_private_dir_all(&project).unwrap();
        let plugin = root.join("plugin");
        create_private_dir_all(&plugin).unwrap();
        let executable = root.join("claude");
        mod executable_fixture {
            include!("../tests/fixtures/executable.rs");
        }
        executable_fixture::write_fixture_executable(
            &executable,
            include_str!("../tests/fixtures/fake_claude.py"),
            || {},
        );
        let config: crate::opencode::Config = serde_json::from_value(json!({"claude_code":{"executable":executable,"mod_dir":plugin,"gateway_url":"http://127.0.0.1:12345"}})).unwrap();
        let module = root.join("thalamus-harness");
        create_private_dir_all(&module).unwrap();
        let (_store, ledger) = open(&module.join("ledger.db"));
        let manager = crate::opencode::Manager::new(
            config,
            module,
            ledger.clone(),
            Arc::new(Core),
            Arc::new(Health::default()),
        )
        .unwrap();
        Self {
            root,
            project,
            manager,
            ledger,
        }
    }
    async fn rpc(&self, body: Value) -> Value {
        rpc(&self.manager, "caller", body).await
    }
    async fn start(&self) -> SessionHandle {
        let reply = self.rpc(json!({"method":"harness.open","params":{"harness":"claude-code","project_root":self.project}})).await;
        assert_eq!(reply["ok"], true, "{reply}");
        serde_json::from_value(reply["session"].clone()).unwrap()
    }
    async fn send(
        &self,
        session: &SessionHandle,
        id: &str,
        class: &str,
        origin: &str,
        text: &str,
    ) -> Value {
        self.rpc(json!({"method":"harness.deliver","params":{"session":session.id,"delivery_id":id,"class":class,"origin":origin,"text":text,"caller":{"caller":"core"},"hold_limit":30000}})).await
    }
    async fn landed(&self, id: &str) -> Receipt {
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let receipt = self
                    .ledger
                    .lock()
                    .unwrap()
                    .record(&DeliveryId(id.into()))
                    .unwrap()
                    .unwrap();
                if matches!(receipt.state, ReceiptState::Landed { .. }) {
                    return receipt;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("delivery never landed")
    }
    fn roots(&self) -> Value {
        serde_json::from_slice(
            &fs::read(self.root.join("thalamus-harness/claude-workers/roots.json")).unwrap(),
        )
        .unwrap()
    }
    fn home(&self) -> PathBuf {
        let processes = self.root.join("thalamus-harness/processes");
        let path = fs::read_dir(processes)
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        let record: host::ProcessRecord = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
        record.launch_dir.join("home")
    }
    async fn close(&self, session: &SessionHandle) {
        assert_eq!(
            self.rpc(json!({"method":"harness.close","params":{"session":session.id}}))
                .await["ok"],
            true
        );
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}
async fn rpc(manager: &crate::opencode::Manager, caller: &str, body: Value) -> Value {
    dispatch_live(
        serde_json::from_value::<Request>(body).unwrap(),
        Some(caller),
        manager,
    )
    .await
    .unwrap()
}
async fn wait_json(path: &Path) -> Value {
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            if let Ok(bytes) = fs::read(path) {
                if let Ok(value) = serde_json::from_slice(&bytes) {
                    return value;
                }
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("JSON file never completed")
}

#[test]
fn config_gateway_requires_numeric_loopback_authority() {
    let root = scratch("claude-gateway-config");
    let mut config = Config {
        executable: root.join("claude"),
        mod_dir: root.clone(),
        gateway_url: "http://127.0.0.1:12345".into(),
        model: default_model(),
    };
    assert!(config.check().is_ok());
    for url in [
        "http://127.0.0.1:12345@external.invalid",
        "http://127.0.0.1:0",
        "http://127.0.0.1:12345/path",
        "https://127.0.0.1:12345",
        "http://localhost:12345",
    ] {
        config.gateway_url = url.into();
        assert!(config.check().is_err(), "accepted {url}");
    }
    fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn open_describe_identity_private_launch_and_close() {
    let f = Fixture::new();
    let session = f.start().await;
    assert_eq!(session.host.harness, HarnessIdentity::ClaudeCode);
    Uuid::parse_str(&session.native_id.0).unwrap();
    let description = f.rpc(json!({"method":"harness.describe"})).await;
    assert_eq!(description["sessions"][0]["lane"], "stream-json");
    assert_eq!(description["sessions"][0]["turn_end_quality"], "weak");
    assert_eq!(description["sessions"][0]["project_root"], json!(f.project));
    let home = f.home();
    let env: Value = wait_json(&home.join("launch-env.json")).await;
    assert_eq!(
        env["ANTHROPIC_API_KEY"],
        "thalamus-dummy-not-an-upstream-credential"
    );
    assert_eq!(env["ANTHROPIC_BASE_URL"], "http://127.0.0.1:12345");
    assert!(env["ANTHROPIC_CUSTOM_HEADERS"]
        .as_str()
        .unwrap()
        .starts_with("x-ck-instance: "));
    assert_eq!(env["CLAUDE_CODE_SUBPROCESS_ENV_SCRUB"], "1");
    let roots = f.roots();
    assert_eq!(roots["roots"][0]["path"], env["CLAUDE_CONFIG_DIR"]);
    assert_eq!(roots["roots"][0]["work_class"], "claude-code-worker");
    assert_eq!(roots["roots"][0]["account_ref"], Value::Null);
    let worker = PathBuf::from(roots["roots"][0]["path"].as_str().unwrap());
    assert_eq!(
        worker.parent().unwrap(),
        f.root.join("thalamus-harness/claude-workers")
    );
    f.close(&session).await;
    assert_eq!(f.roots()["roots"][0]["state"], "done");
    assert!(worker.exists());
    assert!(
        f.rpc(json!({"method":"harness.describe"})).await["sessions"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        f.rpc(json!({"method":"harness.close","params":{"session":session.id}}))
            .await["ok"],
        false
    );
}
#[tokio::test]
async fn deliver_idle_busy_queue_notice_duplicate_interrupt_and_close() {
    let f = Fixture::new();
    let s = f.start().await;
    assert_eq!(
        f.send(&s, "first", "steer", "person", "HOLD").await["ok"],
        true
    );
    f.landed("first").await;
    assert_eq!(
        f.send(&s, "queue", "queue", "person", "after").await["receipt"]["state"]["state"],
        "accepted"
    );
    assert_eq!(
        f.send(&s, "steer", "steer", "person", "next").await["ok"],
        true
    );
    f.landed("steer").await;
    f.landed("queue").await;
    let home = f.home();
    let frames: Vec<Value> = fs::read_to_string(home.join("received.jsonl"))
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    let users: Vec<_> = frames.iter().filter(|v| v["type"] == "user").collect();
    assert_eq!(users.len(), 3);
    assert_eq!(users[0]["priority"], Value::Null);
    assert_eq!(
        users[1]["priority"], "next",
        "busy steer must not cancel tools"
    );
    assert_eq!(users[2]["priority"], Value::Null);
    assert_eq!(
        users[1]["uuid"],
        runner::prompt_uuid(&DeliveryId("steer".into())).to_string()
    );
    let duplicate = f.send(&s, "steer", "steer", "person", "next").await;
    assert_eq!(duplicate["ok"], true);
    assert_eq!(
        f.send(&s, "notice", "steer", "system_notice", "exact notice")
            .await["ok"],
        true
    );
    f.landed("notice").await;
    assert_eq!(
        f.send(&s, "hold", "steer", "person", "HOLD").await["ok"],
        true
    );
    f.landed("hold").await;
    assert_eq!(
        f.rpc(json!({"method":"harness.interrupt","params":{"session":s.id}}))
            .await["ok"],
        true
    );
    assert_eq!(
        rpc(
            &f.manager,
            "outsider",
            json!({"method":"harness.interrupt","params":{"session":s.id}})
        )
        .await["ok"],
        false
    );
    f.close(&s).await;
}
#[tokio::test]
async fn open_refuses_disabled_bad_version_resume_and_foreign_init() {
    let f = Fixture::new();
    assert!(
        serde_json::from_value::<crate::opencode::Config>(json!({"pi":null}))
            .unwrap()
            .claude_code
            .is_none()
    );
    assert_eq!(crate::management::dispatch(serde_json::from_value(json!({"method":"harness.open","params":{"harness":"claude-code","project_root":f.project}})).unwrap(), &f.ledger).unwrap()["error"], "no_adapter");
    let mut options = OpenOptions {
        harness: crate::management::OpenHarness::ClaudeCode,
        native: Some(&NativeSessionId(Uuid::new_v4().to_string())),
        project_root: Some(&f.project),
        ..Default::default()
    };
    assert_eq!(
        f.manager.open_session("caller", options).await.unwrap_err(),
        Refusal::ResumeUnsupported
    );
    options.native = None;
    let exe = f.root.join("claude");
    let original = fs::read_to_string(&exe).unwrap();
    mod executable_fixture {
        include!("../tests/fixtures/executable.rs");
    }
    executable_fixture::write_fixture_executable(
        &exe,
        &original.replace("2.1.291", "2.1.999"),
        || {},
    );
    assert_eq!(
        f.manager.open_session("caller", options).await.unwrap_err(),
        Refusal::HostUnavailable
    );
    executable_fixture::write_fixture_executable(&exe, &original, || {});
    fs::write(f.project.join("bad-init"), "").unwrap();
    let s = f.start().await;
    let _ = f.send(&s, "rejected", "steer", "person", "first").await;
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            if f.roots()["roots"]
                .as_array()
                .unwrap()
                .iter()
                .all(|r| r["state"] == "done")
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(f
        .manager
        .deliver(
            "caller",
            DeliveryRequest {
                delivery_id: DeliveryId("later".into()),
                session: s.id.clone(),
                class: DeliveryClass::Steer,
                origin: DeliveryOrigin::Person,
                text: "must not write".into(),
                caller: thalamus_harness::ledger::DeliveryCaller::Core,
                hold_limit: None
            }
        )
        .await
        .is_err());
    f.close(&s).await;
}

#[tokio::test]
async fn mcp_front_forwards_native_tool_id_and_worker_scope() {
    let mut f = Fixture::new();
    let provider = crate::native_tools::tests::FakeAft::new(30_000);
    f.manager.use_native_provider_for_tests(provider.clone());
    let scope = crate::native_tools::tests::scope();
    let opened = f.rpc(json!({"method":"harness.open","params":{"harness":"claude-code","project_root":f.project,"scope":scope}})).await;
    assert_eq!(opened["ok"], true, "{opened}");
    let s: SessionHandle = serde_json::from_value(opened["session"].clone()).unwrap();
    assert_eq!(
        f.send(&s, "tool", "steer", "person", "MCP").await["ok"],
        true
    );
    let reply = wait_json(&f.home().join("mcp-result.json")).await;
    assert!(
        reply["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("AFT_MODULE_EXECUTED"),
        "{reply}"
    );
    let calls = provider.requests.lock().unwrap().clone();
    let call = &calls
        .iter()
        .find(|(_, body)| body["name"] == "read")
        .unwrap()
        .1;
    assert_eq!(call["tool_call_id"], "module-tool-use");
    assert_eq!(
        provider.opens.lock().unwrap().last().unwrap(),
        &(Some(s.native_id.0.clone()), scope)
    );
    f.close(&s).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires THALAMUS_CLAUDE_BIN (Claude Code 2.1.291) and local Node; loopback fake provider only"]
async fn real_claude_module_session() {
    use std::process::Stdio;
    let f = Fixture::new();
    let repo = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .to_owned();
    let script = f.root.join("provider.mjs");
    fs::write(&script, format!("import {{startFakeProvider}} from '{}'; const p = await startFakeProvider(); console.log(p.url); process.on('SIGTERM', async()=>{{await p.close(); process.exit(0)}});", repo.join("probes/claude-code/fake_provider.mjs").display())).unwrap();
    let mut command = process::private_child(
        std::env::var_os("THALAMUS_NODE_BIN").unwrap_or_else(|| "/opt/homebrew/bin/node".into()),
    );
    command
        .arg(script)
        .env_clear()
        .env("PATH", "/usr/bin:/bin")
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit());

    let child = command.spawn().unwrap();
    let mut provider = Process(child);
    let output = provider.0.stdout.take().unwrap();
    let url = tokio::task::spawn_blocking(move || {
        use std::io::BufRead;
        std::io::BufReader::new(output)
            .lines()
            .next()
            .unwrap()
            .unwrap()
    })
    .await
    .unwrap();
    assert!(!url.ends_with(":8378"));
    let config: crate::opencode::Config = serde_json::from_value(json!({"claude_code":{"executable":PathBuf::from(std::env::var_os("THALAMUS_CLAUDE_BIN").expect("set THALAMUS_CLAUDE_BIN")),"mod_dir":repo.join("claude-plugin/thalamus"),"gateway_url":url}})).unwrap();
    let manager = crate::opencode::Manager::new(
        config,
        f.root.join("real/thalamus-harness"),
        f.ledger.clone(),
        Arc::new(Core),
        Arc::new(Health::default()),
    )
    .unwrap();
    let opened = rpc(&manager,"real",json!({"method":"harness.open","params":{"harness":"claude-code","project_root":f.project}})).await;
    assert_eq!(opened["ok"], true, "{opened}");
    let s: SessionHandle = serde_json::from_value(opened["session"].clone()).unwrap();
    let mut events = manager.claude_events_for_tests("real", &s.id).await;
    let sent = rpc(&manager,"real",json!({"method":"harness.deliver","params":{"session":s.id,"delivery_id":"live","class":"steer","origin":"person","text":"MODULE_INIT hello","caller":{"caller":"core"},"hold_limit":30000}})).await;
    assert_eq!(sent["ok"], true, "{sent}");
    f.landed("live").await;
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            if matches!(
                events.recv().await.unwrap(),
                runner::Event::TurnEnded {
                    outcome: runner::Outcome::Completed,
                    ..
                }
            ) {
                break;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(
        rpc(
            &manager,
            "real",
            json!({"method":"harness.close","params":{"session":s.id}})
        )
        .await["ok"],
        true
    );
}
#[path = "../tests/support/command.rs"]
mod process;
struct Process(std::process::Child);
impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
