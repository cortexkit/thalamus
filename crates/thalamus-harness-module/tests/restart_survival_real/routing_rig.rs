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
        "Striatum v0.1.1 staged by probes/routing-linux/fetch.sh",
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

fn start_model(root: &Path) -> Mock {
    let mut child = Command::new("python3")
        .arg(repo().join("probes/routing-linux/model.py"))
        .arg(root)
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut port = String::new();
    std::io::BufReader::new(child.stdout.take().unwrap())
        .read_line(&mut port)
        .unwrap();
    Mock(child, port.trim().parse().expect("loopback model port"))
}
