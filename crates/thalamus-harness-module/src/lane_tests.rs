use super::*;
use crate::management::{dispatch_live, OpenHarness, Request};

#[path = "../tests/fixtures/executable.rs"]
mod executable_fixture;

fn executable(path: &std::path::Path, source: &str) {
    executable_fixture::write_fixture_executable(path, source, || {});
}

#[test]
#[cfg(target_os = "linux")]
fn fixture_executable_writer_is_not_owned_by_the_test_runner() {
    let root = Scratch(scratch::scratch("fixture-writer"));
    let executable = root.0.join("writer-fixture");
    executable_fixture::write_fixture_executable(&executable, "#!/bin/sh\nexit 0\n", || {
        // A descriptor owned by the runner could be inherited by any concurrent fork.
        // Inspect the actual descriptor table rather than relying on CLOEXEC flags.
        let owned = fs::read_dir("/proc/self/fd")
            .unwrap()
            .filter_map(|entry| fs::read_link(entry.unwrap().path()).ok())
            .any(|target| target == executable);
        assert!(!owned, "test runner owns an executable fixture descriptor");
    });
    assert!(std::process::Command::new(&executable)
        .status()
        .unwrap()
        .success());
}
fn fake_v2(root: &std::path::Path) -> Config {
    let mut config = fake_config(root, true);
    executable(
        &config.executable,
        include_str!("../tests/fixtures/fake_opencode2.py"),
    );
    let plugin = root.join("plugin2");
    fs::create_dir(&plugin).unwrap();
    fs::write(
        plugin.join("server.mjs"),
        "export default {id:'thalamus',setup(){}}",
    )
    .unwrap();
    config.plugin = plugin;
    config
}
fn pi_config(
    root: &std::path::Path,
    binary: PathBuf,
    node: PathBuf,
    models: Value,
) -> crate::pi::Config {
    crate::pi::Config {
        executable: binary,
        node,
        extension: PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../pi-extension/thalamus/index.mjs"),
        agent_dir_root: root.join("pi-agent-root"),
        provider: "probe".into(),
        model: "probe".into(),
        models,
        retry: Some(json!({"enabled":false})),
        mc_lane: Default::default(),
    }
}
fn fake_pi(root: &std::path::Path) -> Config {
    let mut config = fake_config(root, true);
    let binary = root.join("pi");
    executable(&binary, include_str!("../tests/fixtures/fake_pi.py"));
    config.pi = Some(pi_config(
        root,
        binary,
        PathBuf::from("/usr/bin"),
        json!({"providers":{}}),
    ));
    config
}

#[tokio::test]
async fn session_event_subscription_reaches_opencode1_and_pi_but_not_opencode2() {
    for harness in [OpenHarness::Opencode, OpenHarness::Pi] {
        let root = Scratch(scratch::scratch("session-event-subscription"));
        let (store, ledger) = open(&root.0.join("ledger.db"));
        let mut config = if harness == OpenHarness::Pi {
            fake_pi(&root.0)
        } else {
            fake_config(&root.0, true)
        };
        config.session_events = true;
        let manager = Managed::new(
            Manager::new_with_store(
                config,
                root.0.clone(),
                ledger,
                Arc::new(Core(std::sync::Mutex::new(vec![]))),
                Arc::new(Health::default()),
                Some(store),
            )
            .unwrap(),
        );
        let reply = open_rpc(&manager, "caller", harness, &root.0).await;
        assert_eq!(reply["ok"], true, "{reply}");
        let session: SessionHandle = serde_json::from_value(reply["session"].clone()).unwrap();
        manager
            .deliver(
                "caller",
                request(
                    &session,
                    "EVENTS",
                    DeliveryClass::Steer,
                    DeliveryOrigin::Person,
                ),
            )
            .await
            .unwrap();
        let publisher = manager.session_events.as_ref().unwrap();
        let notices = tokio::time::timeout(Duration::from_secs(5), publisher.pending_for_test(1))
            .await
            .expect("adapter subscription produced no event");
        assert!(notices.iter().all(|notice| notice.agent.is_none()));
        assert!(
            notices.iter().all(|notice| {
                let body: Value = serde_json::from_str(&notice.body).unwrap();
                body["harness"] == serde_json::to_value(harness.identity()).unwrap()
                    && crate::session_events::EVENT_NAMES.contains(&notice.event_name.as_str())
            }),
            "{notices:?}"
        );
        let slot = manager.slot("caller").await;
        assert!(slot.lock().await.as_ref().unwrap().event_monitor.is_some());
        manager.shutdown().await;
    }
    let root = Scratch(scratch::scratch("session-events-v2-excluded"));
    let (store, ledger) = open(&root.0.join("ledger.db"));
    let mut config = fake_v2(&root.0);
    config.session_events = true;
    let manager = Managed::new(
        Manager::new_with_store(
            config,
            root.0.clone(),
            ledger,
            Arc::new(Core(std::sync::Mutex::new(vec![]))),
            Arc::new(Health::default()),
            Some(store),
        )
        .unwrap(),
    );
    let reply = open_rpc(&manager, "caller", OpenHarness::Opencode, &root.0).await;
    assert_eq!(reply["ok"], true, "{reply}");
    assert!(manager
        .slot("caller")
        .await
        .lock()
        .await
        .as_ref()
        .unwrap()
        .event_monitor
        .is_none());
    manager.shutdown().await;
}

#[test]
fn provider_configuration_is_an_object_before_model_override() {
    let root = Scratch(scratch::scratch("invalid-provider-config"));
    let config = fake_v2(&root.0);
    let path = root.0.join("harness.json");
    for providers in [json!([]), json!(true), json!(null)] {
        fs::write(
            &path,
            json!({"executable":config.executable,"plugin":config.plugin,"providers":providers})
                .to_string(),
        )
        .unwrap();
        assert!(
            Config::from_path(path.clone()).is_err(),
            "non-object providers could panic at the model override"
        );
    }
}
async fn open_rpc(
    manager: &Manager,
    caller: &str,
    harness: OpenHarness,
    root: &std::path::Path,
) -> Value {
    let request: Request = serde_json::from_value(json!({"method":"harness.open","params":{"harness":harness,"project_root":root,"model":{"provider":"probe","id":"probe"}}})).unwrap();
    dispatch_live(request, Some(caller), manager).await.unwrap()
}
async fn exercise(
    config: Config,
    root: &std::path::Path,
    harness: OpenHarness,
    lane: &str,
    version: &str,
    quality: &str,
) {
    let (_store, ledger) = open(&root.join("ledger.db"));
    let health = Arc::new(Health::default());
    health.connected(true);
    health.storage(None);
    let core = Arc::new(Core(std::sync::Mutex::new(vec![])));
    let manager = Managed::new(
        Manager::new(
            config,
            root.to_owned(),
            ledger.clone(),
            core.clone(),
            health.clone(),
        )
        .unwrap(),
    );
    let project = root.join("project");
    fs::create_dir(&project).unwrap();
    let reply = open_rpc(&manager, "caller", harness, &project).await;
    assert_eq!(
        reply["ok"],
        true,
        "harness did not open: {reply}, {:?}",
        health.report()
    );
    let session: SessionHandle = serde_json::from_value(reply["session"].clone()).unwrap();
    assert_eq!(session.host.harness, harness.identity());
    {
        let slot = manager.slot("caller").await;
        let guard = slot.lock().await;
        let live = guard.as_ref().unwrap();
        match &live.host {
            Host::Opencode(host) => {
                let captured: Value = serde_json::from_slice(
                    &fs::read(host.record().unwrap().state_dir.join("created.json")).unwrap(),
                )
                .unwrap();
                assert_eq!(
                    captured["body"]["model"],
                    json!({"providerID":"probe","id":"probe"}),
                    "starting model was not applied at create"
                );
                assert_eq!(
                    captured["body"]["location"]["directory"],
                    project.to_str().unwrap()
                );
                assert_eq!(captured["header"], project.to_str().unwrap());
            }
            Host::Pi(host) => {
                let captured: Value = serde_json::from_slice(
                    &fs::read(host.lock().await.record().launch_dir.join("captured.json")).unwrap(),
                )
                .unwrap();
                // The fake reports os.getcwd(), which resolves symlinks: on macOS the
                // temp root /var is a link to /private/var, so compare resolved paths.
                assert_eq!(
                    captured["cwd"],
                    fs::canonicalize(&project).unwrap().to_str().unwrap()
                );
                let argv = captured["argv"].as_array().unwrap();
                let model = argv.iter().position(|arg| arg == "--model").unwrap();
                assert_eq!(argv[model + 1], "probe");
                assert!(captured["token_in_env"].is_null());
                assert!(
                    captured["mc_host_runner"].is_null() && captured["magic_context"].is_null(),
                    "the Pi Magic Context lane is on without being configured"
                );
            }
        }
    }
    assert_eq!(
        open_rpc(&manager, "caller", harness, &project).await["session"],
        reply["session"]
    );
    let description = dispatch_live(Request::Describe {}, Some("caller"), &manager)
        .await
        .unwrap();
    let facts = &description["sessions"][0];
    assert_eq!(
        facts["project_root"],
        project.to_string_lossy().as_ref(),
        "opened session lost its accepted root"
    );
    assert_eq!(facts["lane"], lane);
    assert_eq!(facts["version"], version);
    assert_eq!(facts["turn_end_quality"], quality);
    assert_eq!(facts["model"], json!({"provider":"probe","id":"probe"}));
    assert_eq!(health.report().2["sessions"]["caller"]["lane"], lane);
    assert_eq!(
        health.report().2["sessions"]["caller"]["turn_end_quality"],
        quality
    );
    let different = root.join("other");
    fs::create_dir(&different).unwrap();
    let wrong_root = open_rpc(&manager, "caller", harness, &different).await;
    assert_eq!(wrong_root["error"], "project_root_mismatch");
    for origin in [DeliveryOrigin::Person, DeliveryOrigin::SystemNotice] {
        let id = if origin == DeliveryOrigin::Person {
            "person"
        } else {
            "notice"
        };
        let delivery = request(&session, id, DeliveryClass::Steer, origin);
        let mut receipt = manager.deliver("caller", delivery.clone()).await.unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while !matches!(receipt.state, ReceiptState::Landed { .. }) {
            assert!(
                tokio::time::Instant::now() < deadline,
                "delivery did not land: {receipt:?}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
            receipt = manager.deliver("caller", delivery.clone()).await.unwrap();
        }
        assert!(
            matches!(
                receipt.state,
                ReceiptState::Landed {
                    evidence: LandedEvidence::HostHistory { .. },
                    ..
                }
            ),
            "delivery did not land: {receipt:?}"
        );
    }
    assert!(
        core_client::drain_once(&ledger, core.as_ref(), &health)
            .await
            .unwrap()
            > 0
    );
    manager.interrupt("caller", &session.id).await.unwrap();
    manager.close("caller", &session.id).await.unwrap();
    assert!(manager.sessions().await.is_empty());
    assert_eq!(health.report().2["sessions"], json!({}));
}

#[tokio::test]
async fn opencode2_module_opens_records_root_model_and_delivers() {
    let root = Scratch(scratch::scratch("module-opencode2"));
    exercise(
        fake_v2(&root.0),
        &root.0,
        OpenHarness::Opencode,
        "v2",
        "2.0.26",
        "strong",
    )
    .await;
}
#[tokio::test]
async fn pi_module_opens_records_root_model_and_delivers() {
    let root = Scratch(scratch::scratch("module-pi"));
    exercise(
        fake_pi(&root.0),
        &root.0,
        OpenHarness::Pi,
        "rpc",
        "1.3.0",
        "weak",
    )
    .await;
}
#[tokio::test]
async fn session_open_records_accepted_root() {
    let root = Scratch(scratch::scratch("module-root"));
    let (_store, ledger) = open(&root.0.join("ledger.db"));
    let manager = Managed::new(
        Manager::new(
            fake_v2(&root.0),
            root.0.clone(),
            ledger,
            Arc::new(Core(std::sync::Mutex::new(vec![]))),
            Arc::new(Health::default()),
        )
        .unwrap(),
    );
    let project = root.0.join("project");
    fs::create_dir(&project).unwrap();
    let opened = open_rpc(&manager, "caller", OpenHarness::Opencode, &project).await;
    assert_eq!(opened["ok"], true);
    assert_eq!(
        manager.sessions().await[0].project_root.as_deref(),
        Some(project.to_str().unwrap()),
        "session opened without recording its root"
    );
}
#[tokio::test]
async fn opencode2_ignores_magic_context_lane_and_pi_names_native_seam() {
    for harness in [OpenHarness::Opencode, OpenHarness::Pi] {
        let root = Scratch(scratch::scratch("module-lane-flags"));
        let (_store, ledger) = open(&root.0.join("ledger.db"));
        let mut config = if harness == OpenHarness::Pi {
            fake_pi(&root.0)
        } else {
            fake_v2(&root.0)
        };
        config.magic_context.enabled = true;
        if harness == OpenHarness::Pi {
            config.executable = PathBuf::new();
            config.plugin = PathBuf::new();
            config.native_tools.enabled = true;
        }
        if harness == OpenHarness::Opencode {
            config.opencode2 = Some(OpenCode2Config {
                executable: config.executable.clone(),
                plugin: config.plugin.clone(),
                providers: json!({}),
            });
        }
        let manager = Managed::new(
            Manager::new(
                config,
                root.0.clone(),
                ledger,
                Arc::new(Core(std::sync::Mutex::new(vec![]))),
                Arc::new(Health::default()),
            )
            .unwrap(),
        );
        let required: Request = serde_json::from_value(json!({"method":"harness.open","params":{"harness":harness,"project_root":root.0,"requires_magic_context":true}})).unwrap();
        assert_eq!(
            dispatch_live(required, Some("caller"), &manager)
                .await
                .unwrap()["error"],
            "unsupported_policy"
        );
        assert_eq!(
            open_rpc(&manager, "caller", harness, &root.0).await["ok"],
            true
        );
        let metrics = manager.health.report().2;
        assert_eq!(metrics["sessions"]["caller"]["magic_context"], false);
        if harness == OpenHarness::Pi {
            assert_eq!(
                metrics["sessions"]["caller"]["native_tools_reason"],
                crate::pi::NATIVE_TOOLS_UNAVAILABLE
            );
        }
    }
}
#[tokio::test]
async fn opencode2_native_tools_use_the_frozen_owner_catalog() {
    let root = Scratch(scratch::scratch("module-opencode2-native"));
    let (_store, ledger) = open(&root.0.join("ledger.db"));
    let core = Arc::new(Core(std::sync::Mutex::new(vec![])));
    let mut config = fake_v2(&root.0);
    config.native_tools.enabled = true;
    config.native_tools.project_root = Some(root.0.clone());
    config.native_tools.connection_file = Some(root.0.join("connection.json"));
    let mut manager = Manager::new(
        config,
        root.0.clone(),
        ledger,
        core,
        Arc::new(Health::default()),
    )
    .unwrap();
    let provider = crate::native_tools::tests::FakeAft::new(1000);
    manager.native_provider = Some(provider.clone());
    let manager = Managed::new(manager);
    let scope = crate::native_tools::tests::scope();
    let session = manager
        .open_session(
            "caller",
            OpenOptions {
                native_tools: &crate::native_tools::tests::selections(),
                scope: Some(&scope),
                project_root: Some(&root.0),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let result = native_http(
        &manager,
        "/bridge/v2/native-tools/execute",
        json!({"call_id":"native2-call","tool":"read","args":{"filePath":"hello"}}),
    )
    .await;
    assert_eq!(result["result"]["outcome"], "completed");
    assert_eq!(session.host.harness, HarnessIdentity::Opencode);
}

fn lane_provider(pi: bool) -> (ChildGuard, u16) {
    lane_provider_version(pi, false)
}
fn lane_provider_version(pi: bool, v1: bool) -> (ChildGuard, u16) {
    let repo = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let driver = r#"
import json,sys,threading
from http.server import ThreadingHTTPServer
sys.path.insert(0,sys.argv[1])
if sys.argv[2] == 'pi':
    from mock_provider import Mock as Model
else:
    from host import Model
class Provider(Model):
    def do_POST(self):
        class ToolRootOutput:
            def __init__(self, stream): self.stream=stream
            def write(self, data):
                data=data.replace(b'printf PROBE_TOOL',b'pwd; cat thalamus-root-marker.txt')
                if sys.argv[2] == 'v1': data=data.replace(b'"name": "shell"',b'"name": "bash"')
                return self.stream.write(data)
            def __getattr__(self, name): return getattr(self.stream,name)
        self.wfile=ToolRootOutput(self.wfile)
        return super().do_POST()
    def do_GET(self):
        body=json.dumps({'requests':len(Model.requests),'captures':Model.requests}).encode()
        self.send_response(200);self.send_header('Content-Length',str(len(body)));self.end_headers();self.wfile.write(body)
server=ThreadingHTTPServer(('127.0.0.1',0),Provider)
print(server.server_port,flush=True)
server.serve_forever()
"#;
    let mut child = ChildGuard(
        Command::new("python3")
            .args(["-u", "-c", driver])
            .arg(repo.join(if pi { "probes/pi" } else { "probes/opencode2" }))
            .arg(if pi {
                "pi"
            } else if v1 {
                "v1"
            } else {
                "v2"
            })
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap(),
    );
    let mut line = String::new();
    BufReader::new(child.0.stdout.take().unwrap())
        .read_line(&mut line)
        .unwrap();
    (child, line.trim().parse().unwrap())
}
async fn real_session(pi: bool) {
    real_session_version(pi, false, false).await;
}
async fn real_session_version(pi: bool, v1: bool, read_checks: bool) {
    let root = Scratch(scratch::scratch(if pi {
        "real-module-pi"
    } else {
        "real-module-opencode2"
    }));
    let (_provider, port) = lane_provider_version(pi, v1);
    let binary = PathBuf::from(
        std::env::var_os(if pi {
            "THALAMUS_PI_BIN"
        } else if v1 {
            "THALAMUS_OPENCODE_BIN"
        } else {
            "THALAMUS_OPENCODE2_BIN"
        })
        .expect("set the pinned harness executable path"),
    );
    let config = if pi {
        // The launcher reads the operator's agent install/current-version to select
        // a release. That reads outside this test's scratch state and could select a
        // version other than 1.3.0. Run the pinned release executable directly.
        assert!(!fs::read_to_string(&binary).unwrap_or_default().contains("pi_current_file="), "THALAMUS_PI_BIN must name the pinned 1.3.0 release executable (<release>/node_modules/.bin/pi), not the managed launcher");
        let node = std::env::split_paths(&std::env::var_os("PATH").unwrap())
            .find(|dir| dir.join("node").is_file())
            .expect("node on PATH")
            .join("node");
        let mut config = fake_config(&root.0, true);
        config.executable = PathBuf::new();
        config.plugin = PathBuf::new();
        config.pi = Some(pi_config(
            &root.0,
            binary,
            node,
            json!({"providers":{"probe":{"baseUrl":format!("http://127.0.0.1:{port}/v1"),"api":"openai-completions","apiKey":"fake","models":[{"id":"probe","name":"Probe","contextWindow":32768,"maxTokens":1024,"input":["text"],"reasoning":false}]}}}),
        ));
        config
    } else {
        real_config(
            binary,
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(if v1 {
                "../../opencode-plugin/thalamus/index.mjs"
            } else {
                "../../opencode-plugin/thalamus"
            }),
            port,
        )
    };
    let (_store, ledger) = open(&root.0.join("ledger.db"));
    let health = Arc::new(Health::default());
    health.storage(None);
    health.connected(true);
    let manager = Managed::new(
        Manager::new(
            config,
            root.0.clone(),
            ledger.clone(),
            Arc::new(Core(std::sync::Mutex::new(vec![]))),
            health.clone(),
        )
        .unwrap(),
    );
    let project = root.0.join("project");
    fs::create_dir(&project).unwrap();
    fs::write(
        project.join("thalamus-root-marker.txt"),
        "PROJECT_A_TOOL_MARKER",
    )
    .unwrap();
    let opened = open_rpc(
        &manager,
        "caller",
        if pi {
            OpenHarness::Pi
        } else {
            OpenHarness::Opencode
        },
        &project,
    )
    .await;
    assert_eq!(
        opened["ok"],
        true,
        "real module open failed: {opened}, {:?}",
        health.report()
    );
    assert_eq!(
        provider_report(port).await["requests"],
        0,
        "session creation spent model quota"
    );
    let session: SessionHandle = serde_json::from_value(opened["session"].clone()).unwrap();
    assert_eq!(
        manager.sessions().await[0].project_root.as_deref(),
        project.to_str()
    );
    let runner = {
        let slot = manager.slot("caller").await;
        let live = slot.lock().await;
        live.as_ref().unwrap().runner.clone()
    };
    let mut events = match runner {
        Runner::V2(runner) => runner.events(&session).await.unwrap(),
        Runner::Pi(runner) => runner.events(&session).await.unwrap(),
        Runner::V1(runner) => runner.events(&session).await.unwrap(),
        Runner::Claude(_) => unreachable!(),
    };
    for (id, origin) in [
        ("hello", DeliveryOrigin::Person),
        ("notice", DeliveryOrigin::SystemNotice),
    ]
    .into_iter()
    .take(if v1 { 1 } else { 2 })
    {
        let mut delivery = request(&session, id, DeliveryClass::Steer, origin);
        if origin == DeliveryOrigin::Person {
            delivery.text = "TOOL_TURN".into();
        }
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        let mut receipt = manager.deliver("caller", delivery.clone()).await.unwrap();
        while !matches!(receipt.state, ReceiptState::Landed { .. }) {
            assert!(
                tokio::time::Instant::now() < deadline,
                "real receipt never landed: {receipt:?}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
            receipt = manager.deliver("caller", delivery.clone()).await.unwrap();
        }
        assert!(matches!(
            receipt.state,
            ReceiptState::Landed {
                via: LandedVia::Native,
                ..
            }
        ));
        let expected = if origin == DeliveryOrigin::Person {
            1
        } else {
            2
        };
        while provider_report(port).await["requests"].as_u64().unwrap() < expected {
            assert!(
                tokio::time::Instant::now() < deadline,
                "real session never reached the loopback provider, {:?}",
                health.report()
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        // OpenCode may request a session title even when the bridge refuses the
        // conversation's model step. Wait for a successful conversation turn-end
        // event so title generation cannot make a refused turn look successful.
        loop {
            let event = tokio::time::timeout_at(
                deadline,
                std::future::poll_fn(|cx| events.as_mut().poll_next(cx)),
            )
            .await
            .expect("real turn did not end")
            .unwrap()
            .unwrap();
            if let AdapterEventKind::TurnEnded { outcome, .. } = event.kind {
                assert_eq!(
                    outcome,
                    TurnOutcome::Succeeded,
                    "primary model step was refused or failed"
                );
                break;
            }
        }
        if origin == DeliveryOrigin::Person {
            let report = provider_report(port).await;
            assert!(
                report["captures"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|capture| capture["body"]["messages"]
                        .as_array()
                        .is_some_and(|messages| messages.iter().any(|m| m["role"] == "tool"
                            && m.to_string().contains("PROJECT_A_TOOL_MARKER")))),
                "session tool did not read the accepted project's file"
            );
        }
    }
    if read_checks {
        assert_real_read_status(&manager, &session, &opened, pi).await;
    }
    let facts = manager.sessions().await;
    assert_eq!(
        facts[0].version,
        if pi {
            "1.3.0"
        } else if v1 {
            "1.18.35"
        } else {
            "2.0.26"
        }
    );
    assert_eq!(
        facts[0].turn_end_quality,
        if pi || v1 {
            Quality::Weak
        } else {
            Quality::Strong
        }
    );
    manager.interrupt("caller", &session.id).await.unwrap();
    manager.close("caller", &session.id).await.unwrap();
    println!("real module {}: opened one session before provider dispatch, root/model recorded, person and native notice landed, >=2 fake-provider calls, interrupt/close passed",if pi {"Pi 1.3.0"} else {"OpenCode 2.0.26"});
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs a private OpenCode 2.0.26 from THALAMUS_OPENCODE2_BIN"]
async fn real_opencode2_module_session() {
    real_session(false).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs the pinned Pi 1.3.0 release executable from THALAMUS_PI_BIN"]
async fn real_pi_module_session() {
    real_session(true).await;
}

#[tokio::test]
async fn pi_mc_lane_refuses_without_relay_and_binds_the_session_root() {
    let root = Scratch(scratch::scratch("module-pi-mc-lane"));
    let mut config = fake_pi(&root.0);
    let host_runner = root.0.join("mc/host-runner.js");
    fs::create_dir(root.0.join("mc")).unwrap();
    fs::write(&host_runner, "export {};\n").unwrap();
    config.pi.as_mut().unwrap().mc_lane = crate::pi::McLane {
        enabled: true,
        host_runner: Some(host_runner.clone()),
        connection_file: Some(root.0.join("mc/subc.json")),
        storage_dir: Some(root.0.join("mc/store")),
        config_path: Some(root.0.join("mc/magic-context.jsonc")),
    };
    let manager = |config: Config| {
        let (_store, ledger) = open(&root.0.join("ledger.db"));
        Manager::new(
            config,
            root.0.clone(),
            ledger,
            Arc::new(Core(std::sync::Mutex::new(vec![]))),
            Arc::new(Health::default()),
        )
    };
    assert_eq!(
        manager(config.clone())
            .err()
            .expect("the Pi lane started with the relay off")
            .to_string(),
        "mc_lane_requires_relay"
    );
    config.mc_relay = crate::mc_relay::Config {
        enabled: true,
        connection_file: Some(root.0.join("mc/subc.json")),
    };
    let manager = Managed::new(manager(config).unwrap());
    let project = root.0.join("project");
    fs::create_dir(&project).unwrap();
    let opened = open_rpc(&manager, "caller", OpenHarness::Pi, &project).await;
    assert_eq!(opened["ok"], true, "{opened}");
    let slot = manager.slot("caller").await;
    let guard = slot.lock().await;
    let Host::Pi(host) = &guard.as_ref().unwrap().host else {
        unreachable!("a Pi open started another host")
    };
    let record = host.lock().await.record().clone();
    let captured: Value =
        serde_json::from_slice(&fs::read(record.launch_dir.join("captured.json")).unwrap())
            .unwrap();
    assert_eq!(captured["mc_host_runner"], host_runner.to_str().unwrap());
    let binding = &captured["magic_context"];
    assert_eq!(binding["harness"], "pi");
    assert_eq!(binding["serializer_profile"], "pi");
    assert_eq!(binding["project_root"], project.to_str().unwrap());
    assert_eq!(binding["host_runner"], host_runner.to_str().unwrap());
    let settings: Value =
        serde_json::from_slice(&fs::read(record.agent_dir.join("settings.json")).unwrap()).unwrap();
    assert_eq!(settings["compaction"], json!({"enabled": false}));
    drop(guard);
    let session: SessionHandle = serde_json::from_value(opened["session"].clone()).unwrap();
    manager.close("caller", &session.id).await.unwrap();
}

#[tokio::test]
async fn opencode2_and_pi_coexist_with_separate_roots_and_credentials() {
    let root = Scratch(scratch::scratch("module-mixed-lanes"));
    let pi = fake_pi(&root.0).pi;
    let mut config = fake_v2(&root.0);
    config.pi = pi;
    let (_store, ledger) = open(&root.0.join("ledger.db"));
    let manager = Managed::new(
        Manager::new(
            config,
            root.0.clone(),
            ledger,
            Arc::new(Core(std::sync::Mutex::new(vec![]))),
            Arc::new(Health::default()),
        )
        .unwrap(),
    );
    let a = root.0.join("a");
    let b = root.0.join("b");
    fs::create_dir(&a).unwrap();
    fs::create_dir(&b).unwrap();
    let oc = open_rpc(&manager, "opencode", OpenHarness::Opencode, &a).await;
    let pi = open_rpc(&manager, "pi", OpenHarness::Pi, &b).await;
    assert_eq!(oc["ok"], true);
    assert_eq!(pi["ok"], true);
    let sessions = manager.sessions().await;
    assert_eq!(sessions.len(), 2);
    assert!(
        sessions
            .iter()
            .any(|s| s.harness == HarnessIdentity::Opencode
                && s.project_root.as_deref() == a.to_str())
    );
    assert!(sessions
        .iter()
        .any(|s| s.harness == HarnessIdentity::Pi && s.project_root.as_deref() == b.to_str()));
    let oc: SessionHandle = serde_json::from_value(oc["session"].clone()).unwrap();
    let pi: SessionHandle = serde_json::from_value(pi["session"].clone()).unwrap();
    assert_eq!(
        manager
            .deliver(
                "pi",
                request(&oc, "wrong", DeliveryClass::Steer, DeliveryOrigin::Person)
            )
            .await,
        Err(DeliverError::NotAdmitted)
    );
    manager.close("opencode", &oc.id).await.unwrap();
    manager.close("pi", &pi.id).await.unwrap();
}

/// A stand-in for Magic Context's `@cortexkit/pi-magic-context/host-runner` that real Pi loads
/// through the bridge extension. Like the real adapter it would connect to ck-mc directly if no
/// transport were injected; here that throws. Its pass reloads the journal through the
/// extension's owner, sends one relay call naming the bound entry IDs, and puts Magic Context's
/// answer at the head of the view. `control.json` beside it sets the call's deadline; it
/// records fallback questions and completions in files the test reads.
const PI_MC_STUB: &str = r#"
import { appendFileSync, readFileSync } from "node:fs";
import { createHash } from "node:crypto";
const file = (name) => new URL(name, import.meta.url);
const digest = (text) => createHash("sha256").update(text).digest("hex");
export async function createPiBridgeAdapter(options) {
  if (!options.transport) throw new Error("direct ck-mc connection attempted");
  return {
    systemPrompt(input) {
      const systemPrompt = input.renderSystemPrompt ? input.renderSystemPrompt() : input.systemPrompt;
      (this.prepared ??= new Map()).set(input.sessionId, systemPrompt);
      (this.hostPrompts ??= new Map()).set(input.sessionId, input.systemPrompt);
      return { systemPrompt, force: !input.systemPromptOptions?.sections, skipped: true };
    },
    checkSystemPrompt(input) {
      const prepared = this.prepared?.get(input.sessionId);
      const hostPrompt = this.hostPrompts?.get(input.sessionId);
      const blocks = input.systemBlocks;
      const exact = blocks.filter((text) => text === prepared).length;
      const alongside = blocks.filter((text) => text !== prepared);
      const marker = (text) => text.includes('## Magic Context') || text.includes('<magic_context>');
      const reason = prepared === undefined ? "system_prompt_not_prepared" :
        exact > 1 || (exact === 1 && alongside.some((text) => text.includes(prepared) || marker(text))) ? "system_prompt_duplicated" :
          exact === 1 && alongside.some((text) => hostPrompt && text.includes(hostPrompt)) ? "system_prompt_unmanaged_alongside" :
            exact === 1 ? undefined : blocks.some((text) => text.includes(prepared) || marker(text) || (hostPrompt && text.includes(hostPrompt))) ? "system_prompt_modified" : "system_prompt_missing";
      return {
        managed: reason === undefined,
        reason,
        expectedDigest: prepared === undefined ? undefined : digest(prepared),
        blockDigests: blocks.map(digest),
      };
    },
    clearSystemPrompt(sessionId) { this.prepared?.delete(sessionId); },
    async run(input) {
      const branch = options.reloadSession(input.sessionId).readBranchEntries().map((entry) => entry.id);
      const { deadline_ms } = JSON.parse(readFileSync(file("control.json"), "utf8"));
      const facts = { model: input.host.model, contextWindow: input.host.contextWindow, tools: input.host.tools.map((tool) => tool.name) };
      const reply = await options.transport.request("memory.recall",
        new TextEncoder().encode(JSON.stringify({ ids: input.messages.map((m) => m.id), branch, host: facts })),
        { deadlineMs: Date.now() + deadline_ms });
      const memory = new TextDecoder().decode(reply);
      return { kind: "ordinary", receipt: { request_id: "live-" + Date.now() },
        messages: [{ message: { role: "user", content: [{ type: "text", text: memory }], timestamp: Date.now() } }, ...input.messages] };
    },
    isFallbackAdmissible(id) {
      appendFileSync(file("fallbacks.log"), id + "\n");
      return { admissible: true, view: [{ message: { role: "user", content: [{ type: "text", text: "UNMANAGED_FALLBACK" }], timestamp: 0 } }] };
    },
    completeRequest(id, requestId, response) { appendFileSync(file("completions.log"), JSON.stringify({ id, requestId, response }) + "\n"); },
    receipt() { return null; },
    async onSessionDeleted() {},
    async dispose() {},
  };
}
"#;

/// Real Pi 1.3.0 with the bridge extension, Magic Context's lane on, the module's real bridge and
/// MC relay session, a fake Magic Context behind that relay and the probes' loopback model. No
/// ck-mc or SubC daemon runs and the connection file does not exist, so the only Magic Context
/// any call can reach is the one behind the module's relay.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs the pinned Pi 1.3.0 release executable from THALAMUS_PI_BIN"]
async fn real_pi_magic_context_lane() {
    use crate::pi::mc_tests::{pi_mc_launch, Answer, FakeMc};
    use std::sync::atomic::Ordering;
    let root = Scratch(scratch::scratch("real-pi-mc-lane"));
    let (_provider, port) = lane_provider(true);
    assert_ne!(port, 9999);
    let binary = PathBuf::from(std::env::var_os("THALAMUS_PI_BIN").expect("set THALAMUS_PI_BIN"));
    assert!(
        !fs::read_to_string(&binary).unwrap_or_default().contains("pi_current_file="),
        "THALAMUS_PI_BIN must name the pinned 1.3.0 release executable (<release>/node_modules/.bin/pi), not the managed launcher"
    );
    let node = std::env::split_paths(&std::env::var_os("PATH").unwrap())
        .find(|dir| dir.join("node").is_file())
        .expect("node on PATH")
        .join("node");
    let config = pi_config(
        &root.0,
        binary,
        node,
        json!({"providers":{"probe":{"baseUrl":format!("http://127.0.0.1:{port}/v1"),"api":"openai-completions","apiKey":"fake","models":[{"id":"probe","name":"Probe","contextWindow":32768,"maxTokens":1024,"input":["text"],"reasoning":false}]}}}),
    );
    let project = root.0.join("project");
    let mc_dir = root.0.join("mc-stub");
    fs::create_dir(&project).unwrap();
    fs::create_dir(&mc_dir).unwrap();
    let host_runner = mc_dir.join("host-runner.mjs");
    fs::write(&host_runner, PI_MC_STUB).unwrap();
    let control = |deadline_ms: u64| {
        fs::write(
            mc_dir.join("control.json"),
            json!({"deadline_ms":deadline_ms}).to_string(),
        )
        .unwrap()
    };
    control(5_000);
    let (_store, ledger) = open(&root.0.join("ledger.db"));
    let fake = Arc::new(FakeMc::default());
    let (bridge, launch, mc) = pi_mc_launch(&project, ledger.clone(), host_runner, &fake);
    let (host, stdio, handle, native) = crate::pi::start(
        &config,
        &root.0,
        "launch-mc",
        &project,
        None,
        &bridge.url,
        &launch,
        Some(&mc),
        None,
    )
    .await
    .unwrap();
    let Host::Pi(pi_host) = &host else {
        unreachable!()
    };
    let stderr = pi_host.lock().await.stderr_log_path();
    let (process_identity, stop_requested) = {
        let pi_host = pi_host.lock().await;
        (pi_host.record().process.clone(), pi_host.stop_requested())
    };
    let runner = crate::pi::runner(
        ledger,
        Arc::new(Current(Arc::new(Core(std::sync::Mutex::new(vec![]))))),
        Arc::new(Clock),
        &launch,
        lane_facts(Lane::Pi),
        None,
    );
    let session = runner
        .attach(
            &handle,
            native,
            thalamus_harness_pi::runner::PiStdio {
                stdin: Box::new(stdio.stdin),
                stdout: Box::new(stdio.stdout),
                exited: Box::pin(async move {
                    let exit = stdio.exit.await;
                    if stop_requested.load(std::sync::atomic::Ordering::SeqCst) {
                        ExitReason::Stopped
                    } else {
                        ExitReason::from_exit_status(exit.code, exit.signal)
                    }
                }),
                process_identity: Some(process_identity),
            },
        )
        .await
        .unwrap_or_else(|error| {
            panic!(
                "Pi was not admitted: {error:?}; {}",
                fs::read_to_string(&stderr).unwrap_or_default()
            )
        });
    let runner = Runner::Pi(runner);
    launch.attach(runner.clone(), session.clone()).unwrap();
    let wait = |what: &'static str, done: Box<dyn Fn() -> bool + Send>| {
        let stderr = stderr.clone();
        async move {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
            while !done() {
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "timed out waiting for {what}; Pi stderr: {}",
                    fs::read_to_string(&stderr).unwrap_or_default()
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    };
    let seen = |n: usize| {
        let fake = fake.clone();
        Box::new(move || fake.seen.lock().unwrap().len() >= n) as Box<dyn Fn() -> bool + Send>
    };
    let refusals = || {
        fs::read_to_string(&stderr)
            .unwrap_or_default()
            .lines()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .filter(|entry| entry["code"] == "THALAMUS_MODEL_SEND_REFUSED")
            .map(|entry| entry["reason"].as_str().unwrap_or_default().to_owned())
            .collect::<Vec<_>>()
    };

    // Magic Context's memory reaches the model through the module.
    fake.push(Answer::Bytes(b"MC_MEMORY_PI_LIVE".to_vec()));
    runner
        .submit(
            &session,
            request(
                &session,
                "mc-memory",
                DeliveryClass::Steer,
                DeliveryOrigin::Person,
            ),
        )
        .await
        .unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while provider_report(port).await["requests"].as_u64().unwrap() < 1 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "no model request; Pi stderr: {}",
            fs::read_to_string(&stderr).unwrap_or_default()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let capture = provider_report(port).await;
    assert!(
        capture["captures"][0]["body"]["messages"]
            .to_string()
            .contains("MC_MEMORY_PI_LIVE"),
        "Magic Context's view did not reach the model: {capture}"
    );
    let first: Value = serde_json::from_slice(&fake.seen.lock().unwrap()[0]).unwrap();
    let ids = first["ids"].as_array().unwrap();
    assert!(!ids.is_empty());
    for id in ids {
        assert!(
            id.as_str()
                .is_some_and(|id| id.len() == 8 && id.bytes().all(|b| b.is_ascii_hexdigit())),
            "not a Pi journal entry ID: {id}"
        );
        assert!(
            first["branch"].as_array().unwrap().contains(id),
            "bound entry {id} is not on the reloaded branch"
        );
    }
    assert_eq!(first["host"]["model"]["provider"], "probe");
    assert_eq!(first["host"]["contextWindow"], 32768 - 1024);
    assert!(!first["host"]["tools"].as_array().unwrap().is_empty());
    wait(
        "the clean completion",
        Box::new({
            let log = mc_dir.join("completions.log");
            move || fs::read_to_string(&log).is_ok_and(|log| log.contains("\"status\":200"))
        }),
    )
    .await;
    let sent = || async move { provider_report(port).await["requests"].as_u64().unwrap() };
    let before = sent().await;

    // A relay deadline fails the step by name; Magic Context's late reply is never applied.
    control(300);
    fake.push(Answer::Late(
        Duration::from_millis(1_500),
        b"LATE_MEMORY".to_vec(),
    ));
    runner
        .submit(
            &session,
            request(
                &session,
                "mc-deadline",
                DeliveryClass::Steer,
                DeliveryOrigin::Person,
            ),
        )
        .await
        .unwrap();
    wait("the deadline call", seen(2)).await;
    wait(
        "the deadline refusal",
        Box::new({
            let stderr = stderr.clone();
            move || {
                fs::read_to_string(&stderr)
                    .unwrap_or_default()
                    .contains("\"reason\":\"deadline\"")
            }
        }),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(2_000)).await;
    assert_eq!(
        fake.late_ready.load(Ordering::SeqCst),
        0,
        "the module still awaited the late reply"
    );
    assert_eq!(sent().await, before, "the deadline step reached the model");

    // Interrupting Pi mid-pass cancels the relay call by name.
    control(10_000);
    let abandoned = fake.abandoned.load(Ordering::SeqCst);
    fake.push(Answer::Hold);
    runner
        .submit(
            &session,
            request(
                &session,
                "mc-cancel",
                DeliveryClass::Steer,
                DeliveryOrigin::Person,
            ),
        )
        .await
        .unwrap();
    wait("the held call", seen(3)).await;
    runner
        .interrupt(&session, "live test cancel")
        .await
        .unwrap();
    wait(
        "the relay cancel",
        Box::new({
            let fake = fake.clone();
            move || fake.abandoned.load(Ordering::SeqCst) > abandoned
        }),
    )
    .await;
    wait(
        "the abort refusal",
        Box::new({
            let stderr = stderr.clone();
            move || {
                fs::read_to_string(&stderr)
                    .unwrap_or_default()
                    .contains("\"reason\":\"aborted\"")
            }
        }),
    )
    .await;
    assert_eq!(sent().await, before, "the cancelled step reached the model");

    // A stopped Magic Context gives relay_unavailable and no fallback send.
    control(5_000);
    fake.push(Answer::Lost);
    runner
        .submit(
            &session,
            request(
                &session,
                "mc-outage",
                DeliveryClass::Steer,
                DeliveryOrigin::Person,
            ),
        )
        .await
        .unwrap();
    wait("the outage call", seen(4)).await;
    wait(
        "the outage refusal",
        Box::new({
            let stderr = stderr.clone();
            move || {
                fs::read_to_string(&stderr)
                    .unwrap_or_default()
                    .contains("\"reason\":\"relay_unavailable\"")
            }
        }),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(sent().await, before, "the outage step reached the model");
    assert!(
        !mc_dir.join("fallbacks.log").exists(),
        "a relay failure asked for a fallback"
    );
    let reasons = refusals();
    for reason in ["deadline", "aborted", "relay_unavailable"] {
        assert!(
            reasons.iter().any(|r| r == reason),
            "no {reason} refusal in {reasons:?}"
        );
    }
    assert!(
        !mc.connection_file.exists(),
        "something created a direct Magic Context connection file"
    );
    for (_, opened_root, harness, _) in fake.opened.lock().unwrap().iter() {
        assert_eq!(opened_root, &project);
        assert_eq!(harness, "pi");
    }
    bridge.revoke(&launch);
    let Host::Pi(pi_host) = host else {
        unreachable!()
    };
    let _ = pi_host.lock().await.shutdown().await;
    println!(
        "real Pi 1.3.0 Magic Context lane: memory via the module relay, {} relay calls, deadline/aborted/relay_unavailable refused with no model request, no fallback",
        fake.seen.lock().unwrap().len()
    );
}

async fn assert_real_read_status(
    manager: &Manager,
    session: &SessionHandle,
    opened: &Value,
    pi: bool,
) {
    use thalamus_harness::read_surface::{Role, ToolStatus};
    let page = manager
        .read("caller", &session.id, None, 200)
        .await
        .unwrap();
    assert!(!page.reset);
    assert!(page
        .entries
        .iter()
        .any(|e| e.role == Role::Assistant && e.text == "PROBE_DONE"));
    let tool = page
        .entries
        .iter()
        .find(|e| {
            e.tool
                .as_ref()
                .is_some_and(|t| t.status == ToolStatus::Completed)
        })
        .expect("real host stored no completed tool");
    assert!(tool.text.contains("PROJECT_A_TOOL_MARKER"));
    let arguments = tool.tool.as_ref().unwrap();
    assert_eq!(arguments.arguments_source, "host_history");
    assert!(
        serde_json::from_str::<Value>(&arguments.arguments).unwrap()["command"]
            .as_str()
            .unwrap()
            .contains("thalamus-root-marker.txt")
    );
    assert!(page
        .entries
        .iter()
        .any(|e| e.usage.as_ref().is_some_and(|u| u.input > 0)));
    let status = manager.status("caller", &session.id).await.unwrap();
    assert_eq!(status["result_text"], "PROBE_DONE");
    assert_eq!(status["session_ref"], opened["session_ref"]);
    assert!(status["last_turn"]["ended_at_ms"].as_u64().is_some());
    assert!(status["usage_total"]["input"].as_u64().unwrap() > 0);
    if pi {
        assert!(status.get("todos").is_none());
    }
    assert_eq!(
        manager
            .read("other", &session.id, None, 200)
            .await
            .unwrap_err(),
        thalamus_harness::read_surface::ReadError::NotAdmitted
    );
    assert_eq!(
        manager.status("other", &session.id).await.unwrap_err(),
        thalamus_harness::read_surface::ReadError::NotAdmitted
    );
    println!("read/status: real tool result, host-source arguments, optional usage, finished result, session_ref and owner-only access passed");
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs pinned OpenCode 1.18.35 in THALAMUS_OPENCODE_BIN; loopback fake provider"]
async fn real_opencode1_read_and_status() {
    real_session_version(false, true, true).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs pinned OpenCode 2.0.26 in THALAMUS_OPENCODE2_BIN; loopback fake provider"]
async fn real_opencode2_read_and_status() {
    real_session_version(false, false, true).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs pinned Pi 1.3.0 in THALAMUS_PI_BIN; loopback fake provider"]
async fn real_pi_read_and_status() {
    real_session_version(true, false, true).await;
}
