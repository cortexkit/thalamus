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
        let config: crate::opencode::Config = serde_json::from_value(json!({"allowed_roots":[root],"claude_code":{"executable":executable,"mod_dir":plugin,"gateway_url":"http://127.0.0.1:12345"}})).unwrap();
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
        gateway_registration: false,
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
    let opened = f.rpc(json!({"method":"harness.open","params":{"harness":"claude-code","project_root":f.project,"scope":scope,"native_tools":crate::native_tools::tests::selections()}})).await;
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

#[tokio::test]
async fn mcp_carrier_uses_the_frozen_lane_reply_budget() {
    use crate::native_tools::{OpenedRoute, Outcome, Provider, Route};
    struct Catalog;
    #[async_trait]
    impl Route for Catalog {
        async fn request(&self, body: Value, _: Duration) -> Result<Value, Outcome> {
            assert_eq!(body["name"], "tool.catalog");
            let mut catalog = crate::native_tools::tests::catalog(7);
            for tool in catalog["tools"].as_array_mut().unwrap() {
                match tool["name"].as_str().unwrap() {
                    "edit" => tool["reply"]["max_ms"] = json!(300_000),
                    "write" => {
                        tool.as_object_mut().unwrap().remove("reply");
                    }
                    _ => {}
                }
            }
            Ok(catalog)
        }
        async fn close(&self) {}
    }
    #[async_trait]
    impl Provider for Catalog {
        async fn modules(&self) -> Result<Vec<String>, Outcome> {
            Ok(vec!["aft".into()])
        }
        async fn open(
            &self,
            _: &str,
            _: Option<&str>,
            _: Option<&SessionScope>,
        ) -> Result<OpenedRoute, Outcome> {
            Ok(OpenedRoute {
                route: Arc::new(Catalog),
                pushes: tokio::sync::mpsc::channel(1).1,
            })
        }
    }
    let f = Fixture::new();
    let lane = crate::native_tools::Lane::freeze(
        Arc::new(Catalog),
        f.ledger.clone(),
        crate::native_tools::tests::scope(),
        &crate::native_tools::tests::selections(),
    )
    .await
    .unwrap();
    let carrier = Carrier {
        lane: Some(lane),
        ..Default::default()
    };
    for (name, millis) in [("read", 7), ("edit", 300_000), ("write", 120_000)] {
        assert_eq!(
            mcp::ToolCarrier::call_deadline(&carrier, name, &json!({})),
            Some(Duration::from_millis(millis)),
            "{name}"
        );
    }
    assert_eq!(
        mcp::ToolCarrier::call_deadline(&carrier, "absent", &json!({})),
        None
    );
    assert_eq!(
        mcp::ToolCarrier::call_deadline(&Carrier::default(), "read", &json!({})),
        None
    );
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
    let config: crate::opencode::Config = serde_json::from_value(json!({"allowed_roots":[f.root],"claude_code":{"executable":PathBuf::from(std::env::var_os("THALAMUS_CLAUDE_BIN").expect("set THALAMUS_CLAUDE_BIN")),"mod_dir":repo.join("claude-plugin/thalamus"),"gateway_url":url}})).unwrap();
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

#[derive(Default)]
struct FakeGateway {
    calls: StdMutex<Vec<(String, Value)>>,
    fail_register: bool,
    fail_unregister: bool,
    process_root: PathBuf,
}
#[async_trait]
impl crate::gateway_client::GatewayClient for FakeGateway {
    async fn call(
        &self,
        method: &str,
        params: Value,
    ) -> Result<Value, crate::gateway_client::GatewayError> {
        if method == "instance.register" {
            assert!(
                !self.process_root.exists()
                    || fs::read_dir(&self.process_root).unwrap().next().is_none(),
                "registration must precede host launch"
            );
        }
        self.calls.lock().unwrap().push((method.into(), params));
        if (self.fail_register && method == "instance.register")
            || (self.fail_unregister && method == "instance.unregister")
        {
            Err(crate::gateway_client::GatewayError)
        } else {
            Ok(json!({"expires_at_ms":120000}))
        }
    }
}
impl FakeGateway {
    async fn wait(&self, op: &str) -> Value {
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                if let Some((_, params)) = self
                    .calls
                    .lock()
                    .unwrap()
                    .iter()
                    .find(|(method, _)| method == op)
                {
                    return params.clone();
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("gateway operation never arrived")
    }
}
fn registered_manager(f: &Fixture, fail_register: bool) -> (Manager, Arc<FakeGateway>) {
    let root = f.root.join("registered-harness");
    create_private_dir_all(&root).unwrap();
    let manager = Manager::new(
        Config {
            executable: f.root.join("claude"),
            mod_dir: f.root.join("plugin"),
            gateway_url: "http://127.0.0.1:12345".into(),
            model: default_model(),
            gateway_registration: false,
        },
        root.clone(),
        f.ledger.clone(),
        Arc::new(Core),
        Arc::new(Health::default()),
    )
    .unwrap();
    let gateway = Arc::new(FakeGateway {
        process_root: root.join("processes"),
        fail_register,
        ..Default::default()
    });
    manager.use_gateway_for_tests(gateway.clone());
    (manager, gateway)
}
async fn open_registered(manager: &Manager, f: &Fixture) -> Result<SessionHandle, Refusal> {
    manager
        .open(
            "caller",
            OpenOptions {
                project_root: Some(&f.project),
                ..Default::default()
            },
            None,
        )
        .await
}
#[tokio::test]
async fn gateway_register_precedes_launch_and_admission_precedes_unregister_after_exit() {
    let f = Fixture::new();
    let (manager, gateway) = registered_manager(&f, false);
    let session = open_registered(&manager, &f).await.unwrap();
    let registration = gateway.wait("instance.register").await;
    assert_eq!(registration["native_session_id"], session.native_id.0);
    assert_eq!(registration["model"], default_model());
    assert_eq!(registration["credential_source"], "claustrum");
    assert!(registration.get("account_pool").is_none());
    manager
        .deliver(
            "caller",
            thalamus_harness::ledger::DeliveryRequest {
                delivery_id: DeliveryId("registered-prompt".into()),
                session: session.id.clone(),
                class: DeliveryClass::Steer,
                origin: DeliveryOrigin::Person,
                text: "hello".into(),
                caller: thalamus_harness::ledger::DeliveryCaller::Core,
                hold_limit: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        gateway.wait("instance.admission").await["status"],
        "admitted"
    );
    manager.close("caller", &session.id).await.unwrap();
    assert_eq!(
        gateway.wait("instance.unregister").await["instance_token"],
        registration["instance_token"]
    );
    assert!(
        fs::read_dir(f.root.join("registered-harness/processes"))
            .unwrap()
            .next()
            .is_none(),
        "unregister follows confirmed exit"
    );
}
#[tokio::test]
async fn gateway_registration_failure_never_spawns_a_host() {
    let f = Fixture::new();
    let (manager, gateway) = registered_manager(&f, true);
    assert_eq!(
        open_registered(&manager, &f).await,
        Err(Refusal::HostUnavailable)
    );
    assert_eq!(gateway.calls.lock().unwrap().len(), 1);
    assert!(!f.root.join("registered-harness/processes").exists());
}
#[tokio::test]
async fn gateway_reports_refused_init_before_stopping_and_unregistering() {
    let f = Fixture::new();
    let (manager, gateway) = registered_manager(&f, false);
    fs::write(f.project.join("bad-init"), "").unwrap();
    let session = open_registered(&manager, &f).await.unwrap();
    manager
        .deliver(
            "caller",
            thalamus_harness::ledger::DeliveryRequest {
                delivery_id: DeliveryId("bad-registered-prompt".into()),
                session: session.id.clone(),
                class: DeliveryClass::Steer,
                origin: DeliveryOrigin::Person,
                text: "BAD_INIT".into(),
                caller: thalamus_harness::ledger::DeliveryCaller::Core,
                hold_limit: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        gateway.wait("instance.admission").await["status"],
        "refused"
    );
    gateway.wait("instance.unregister").await;
    manager.close("caller", &session.id).await.unwrap();
}
#[tokio::test(start_paused = true)]
async fn gateway_launch_renewal_preserves_identity_and_never_requests_platform_keys() {
    let gateway = Arc::new(FakeGateway::default());
    let launch = crate::gateway_client::Launch::register(
        gateway.clone(),
        "token".into(),
        "session".into(),
        "model",
    )
    .await
    .unwrap();
    tokio::time::advance(crate::gateway_client::RENEW_INTERVAL).await;
    launch.renew().await.unwrap();
    launch.admission(false).await.unwrap();
    launch.unregister().await.unwrap();
    let calls = gateway.calls.lock().unwrap();
    assert_eq!(
        calls.iter().map(|(op, _)| op.as_str()).collect::<Vec<_>>(),
        vec![
            "instance.register",
            "instance.renew",
            "instance.admission",
            "instance.unregister"
        ]
    );
    for (_, params) in calls.iter() {
        assert_eq!(params["instance_token"], "token");
        assert_eq!(params["native_session_id"], "session");
        assert!(params.get("account_pool").is_none());
    }
}

#[tokio::test]
async fn gateway_registration_is_renewed_while_an_idle_host_lives() {
    let f = Fixture::new();
    let (manager, gateway) = registered_manager(&f, false);
    let session = open_registered(&manager, &f).await.unwrap();
    tokio::time::pause();
    tokio::time::advance(crate::gateway_client::RENEW_INTERVAL).await;
    tokio::time::resume();
    let renewed = gateway.wait("instance.renew").await;
    assert_eq!(renewed["native_session_id"], session.native_id.0);
    assert_eq!(renewed["lifetime_ms"], 120000);
    manager.close("caller", &session.id).await.unwrap();
}

#[tokio::test]
async fn gateway_unregister_failure_does_not_skip_confirmed_exit_cleanup() {
    let f = Fixture::new();
    let (manager, _) = registered_manager(&f, false);
    let gateway = Arc::new(FakeGateway {
        fail_unregister: true,
        process_root: f.root.join("registered-harness/processes"),
        ..Default::default()
    });
    manager.use_gateway_for_tests(gateway.clone());
    let session = open_registered(&manager, &f).await.unwrap();
    assert_eq!(
        manager.close("caller", &session.id).await,
        Err(CloseSessionError::TransportUnavailable)
    );
    gateway.wait("instance.unregister").await;
    let roots: Value = serde_json::from_slice(
        &fs::read(f.root.join("registered-harness/claude-workers/roots.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(
        roots["roots"][0]["state"], "done",
        "gateway outage must not keep a confirmed-exited worker active"
    );
    assert!(fs::read_dir(f.root.join("registered-harness/processes"))
        .unwrap()
        .next()
        .is_none());
}
