//! Shared loopback Claude Code, routing, vault, and catalog setup.
use super::staging_cases::no_tools_plan;
use super::*;
use std::io::BufRead;

pub(super) const SESSION: &str = "routing-spend";
pub(super) const HOST: &str = "claude-code";
pub(super) const MODEL: &str = "claude-haiku-5-5";

pub(super) fn write_json(root: &Path, file: &str, body: &Value) {
    let path = root.join(file);
    let pending = path.with_extension("pending");
    std::fs::write(&pending, body.to_string()).unwrap();
    std::fs::rename(pending, path).unwrap();
}

pub(super) fn lines(root: &Path, name: &str) -> Vec<Value> {
    let text = std::fs::read_to_string(root.join(name)).unwrap_or_default();
    // The writer can be appending the last line while we take this snapshot.
    text.split_inclusive('\n')
        .filter(|line| line.ends_with('\n'))
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

pub(super) fn key(name: &str) -> String {
    format!("apikey:anthropic:thalamus-fixture-{name}")
}

pub(super) fn plan(with_tool: bool) -> Value {
    let mut plan = no_tools_plan();
    if with_tool {
        plan["tool_items"] = json!([{"provider":"aft","preset":"worker","params":{}}]);
        plan["composition"]["providers"] = json!([{"provider":"aft","tools":[
            {"name":"read","capabilities":["code.read/v1"]}]}]);
        plan["composition_digest"] = json!(
            cortexkit_role_tool_provider::catalog::composition_digest(&plan["composition"],)
                .unwrap()
        );
    }
    plan
}

pub(super) async fn start(
    root: &Path,
    config_store: Option<&Path>,
    configure: impl FnOnce(&mut Value, &Path),
) -> (Rig, Mock) {
    let model = start_model(root);
    let claude = staged(
        "THALAMUS_CLAUDE_CODE_BIN",
        "Claude Code staged by probes/claude-code-linux/fetch.sh",
    );
    let routing = ckdev_binary(staged(
        "THALAMUS_ROUTING_BIN",
        "Striatum staged for the trial",
    ));
    let cap = root.join("name-final-refusals");
    std::fs::write(&cap, "").unwrap();
    scratch::create_private_dir_all(&root.join("config/cortexkit")).unwrap();
    write_json(
        &root.join("config/cortexkit"),
        "striatum.jsonc",
        &json!({
            "catalog":{"poll_ms":500},
            "accounts":{"strategy":"ordered","order":[key("initial"),key("approved"),key("replacement")]},
            "runners":[{"module":MODULE_ID}],
        }),
    );
    let rig = Rig::start_configured_with_store(root, json!({"claude_code":{
        "executable":claude, "version":thalamus_harness_module::claude_code::process::PINNED_VERSION,
        "plugin":repo().join("claude-code-plugin/thalamus"),
    }}), json!({
        "THALAMUS_TEST_CLAUDE_ROUTING_UPSTREAM":format!("127.0.0.1:{}", model.1),
        "THALAMUS_TEST_ROUTING_FINAL_REFUSALS":cap,
        "THALAMUS_TEST_ROUTING_TRACE":root.join("routing.jsonl"),
    }), None, None, config_store, |modules, fixture| {
        modules["striatum"] = json!({"program":routing,"reserved":true,"registration_channel":true,
            "env":{"HOME":root.join("home"),"XDG_CONFIG_HOME":root.join("config")}});
        modules["claustrum"]["env"]["FIXTURE_REAL_ROUTING"] = json!(root);
        modules["prefrontal-core"]["env"]["FIXTURE_ROUTING_SCOPE"] = json!("1");
        for id in ["fusiform", "aft"] {
            modules[id] = json!({"program":fixture,"reserved":true,"registration_channel":true,
                "env":{"FIXTURE_EVIDENCE":root.join(id)}});
        }
        modules["fusiform"]["env"]["FIXTURE_REAL_ROUTING"] = json!(root);
        configure(modules, fixture);
    }).await;
    (rig, model)
}

pub(super) async fn routing_ready(rig: &Rig, view: Option<&Value>) {
    let deadline = Instant::now() + Duration::from_secs(75);
    loop {
        let health = request(
            &mut rig.control().await,
            1,
            json!({"op":"supervisor.health_probe","module_id":"striatum"}),
        )
        .await;
        if health.as_ref().is_ok_and(|health| {
            let metrics = &health["metrics"];
            let loaded = &metrics["brocaReachability"]["view"];
            metrics["serving"] == true
                && metrics["pricingReady"] == true
                && loaded.is_string()
                && view.is_none_or(|view| loaded == &view.to_string())
        }) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "Striatum did not load view {view:?}, last health {health:?}\n{}",
            logs(&rig.root)
        );
        sleep(Duration::from_millis(250)).await;
    }
}

pub(super) fn routing_process(rig: &Rig) -> ProcessIdentity {
    let exe = ckdev_binary(staged(
        "THALAMUS_ROUTING_BIN",
        "Striatum staged for the trial",
    ));
    processes_running(&exe)
        .into_iter()
        .find_map(|(id, parent)| (parent == rig.daemon_pid()).then_some(id))
        .expect("the test daemon's Routing process")
}

pub(super) async fn stop_routing(rig: &Rig) -> ProcessIdentity {
    let before = routing_process(rig);
    request_within(
        &mut rig.control().await,
        1,
        json!({"op":"supervisor.stop_for_update","module_id":"striatum","within_ms":10_000}),
        Duration::from_secs(15),
    )
    .await
    .expect("stop Routing for update");
    let end = Instant::now() + Duration::from_secs(10);
    while !proven_gone(&before) {
        assert!(Instant::now() < end, "Routing did not stop: {before:?}");
        sleep(Duration::from_millis(100)).await;
    }
    before
}

pub(super) async fn start_routing(rig: &Rig, before: &ProcessIdentity, view: Option<&Value>) {
    request(
        &mut rig.control().await,
        1,
        json!({"op":"supervisor.set_enabled","module_id":"striatum","enabled":true}),
    )
    .await
    .expect("bring Routing back");
    routing_ready(rig, view).await;
    let after = routing_process(rig);
    assert_ne!(*before, after, "the daemon did not replace Routing");
    eprintln!("Routing restarted from {before:?} to {after:?}");
}

pub(super) fn start_route_relay(root: &Path, module: &str) -> Mock {
    let mut child = Command::new("python3")
        .arg(relay_script(root))
        .arg("serve")
        .arg(root)
        .arg(module)
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut port = String::new();
    std::io::BufReader::new(child.stdout.take().unwrap())
        .read_line(&mut port)
        .unwrap();
    let relay = Mock(child, port.trim().parse().expect("loopback relay port"));
    std::fs::write(
        root.join(format!("{module}-relay-port")),
        relay.1.to_string(),
    )
    .unwrap();
    relay
}

pub(super) fn relay_module(root: &Path, modules: &mut Value, module_id: &str, relay: &str) {
    fn quote(path: &Path) -> String {
        format!("'{}'", path.to_str().unwrap().replace('\'', "'\"'\"'"))
    }
    let module = &mut modules[module_id];
    let real = Path::new(module["program"].as_str().unwrap());
    let launch = root.join(format!("bin/{relay}-via-relay"));
    thalamus_harness::test_support::write_executable(
        &launch,
        format!(
            "#!/bin/sh\nexec python3 {} launch {} {relay} {} \"$@\"\n",
            quote(&relay_script(root)),
            quote(root),
            quote(real),
        )
        .as_bytes(),
    )
    .unwrap();
    module["program"] = json!(launch);
}

fn relay_script(root: &Path) -> PathBuf {
    if root.join("first-step-trial").is_file() {
        repo().join("crates/thalamus-harness-module/tests/fixtures/first_step_wire.py")
    } else {
        repo().join("probes/routing-linux/relay.py")
    }
}

fn start_model(root: &Path) -> Mock {
    let mut command = Command::new("python3");
    if root.join("first-step-trial").is_file() {
        command.arg(relay_script(root)).arg("model");
    } else {
        command.arg(repo().join("probes/routing-linux/model.py"));
    }
    let mut child = command.arg(root).stdout(Stdio::piped()).spawn().unwrap();
    let mut port = String::new();
    std::io::BufReader::new(child.stdout.take().unwrap())
        .read_line(&mut port)
        .unwrap();
    Mock(child, port.trim().parse().expect("loopback model port"))
}
