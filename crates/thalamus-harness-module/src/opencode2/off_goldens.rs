use super::*;
use crate::runner::{
    stand_in::owner,
    test_fakes::{FakeProvider, ProviderHandle},
    Runner,
};
use crate::{RunnerAssembly, StoreAssembly};
use serde_json::value::RawValue;
use std::fs;
use std::os::unix::fs::PermissionsExt as _;
use std::path::Path;

#[tokio::test]
async fn off_mode_matches_the_legacy_heads_server_byte_for_byte() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let executable = root.join("opencode");
    fs::write(
        &executable,
        b"#!/bin/sh\n[ \"$1\" = --version ] || exit 1\nprintf 'opencode v2.4.2\\n'\n",
    )
    .unwrap();
    fs::set_permissions(&executable, fs::Permissions::from_mode(0o700)).unwrap();
    let plugin = root.join("plugin");
    fs::create_dir(&plugin).unwrap();
    fs::write(plugin.join("index.ts"), b"export {}\n").unwrap();
    let config = Config {
        fork_tools: false,
        worker_server: false,
        drain_max_minutes: crate::config::default_drain_max_minutes(),
        executable,
        plugin: plugin.clone(),
        loader: None,
        providers: json!({}),
        hosts: Default::default(),
    };
    let (store, ledger) = crate::tests::open(&root.join("store.db"));
    let host = Arc::new(Opencode2Host::new(ledger.clone(), config, &root));
    let workers = root.join("opencode2-worker-server");
    let workers_holder = thalamus_holder::record::record_path(
        &thalamus_holder::holders_dir(&root),
        "opencode2-workers",
    );
    assert!(!workers.exists() && !workers_holder.exists());

    host.seams.launch_spec.set(Mutex::new(None)).unwrap();
    let stopped = host.start_server().await.unwrap_err();
    assert_eq!(stopped["error"], "test_launch_captured", "{stopped}");
    let mut spec = host
        .seams
        .launch_spec
        .get()
        .unwrap()
        .lock()
        .unwrap()
        .take()
        .unwrap();
    // Omit ambient values, but keep launcher-owned names even if the ambient value
    // happens to be identical (for example, SHELL=/bin/sh).
    spec.env.retain(|key, value| {
        key.starts_with("OPENCODE_")
            || matches!(
                key.as_str(),
                "HOME"
                    | "SHELL"
                    | "TMPDIR"
                    | "XDG_CACHE_HOME"
                    | "XDG_CONFIG_HOME"
                    | "XDG_DATA_HOME"
                    | "XDG_STATE_HOME"
                    | "THALAMUS_BRIDGE_STATE_DIRECTORY"
                    | "THALAMUS_OPENCODE_VERSION"
            )
            || std::env::var(key).as_ref() != Ok(value)
    });
    let launch_nonce = spec.inventory.as_ref().unwrap().record["launch"]
        .as_str()
        .unwrap()
        .to_owned();

    // The stand-in server below lists Anthropic models, which OpenCode does only for a
    // provider in its launch file. Name it there after the launch was recorded.
    let launch = host.state_dir.join("opencode.json");
    let mut settings: Value = serde_json::from_slice(&fs::read(&launch).unwrap()).unwrap();
    settings["enabled_providers"] = json!(["anthropic"]);
    fs::write(&launch, settings.to_string()).unwrap();

    let mut created = false;
    let server = super::prompt_tests::server_replying(32, false, false, move |request| {
        let (method, target) = request.split_once(' ').unwrap();
        let path = target.split_ascii_whitespace().next().unwrap();
        match (method, path) {
            ("GET", path) if path.starts_with("/api/plugin?") => (200, json!({"data":[{
                "id":"thalamus", "source":{"type":"local", "path":plugin}, "state":{"status":"active"},
            }]})),
            ("GET", path) if path.starts_with("/api/model?") => (200, json!({"data":[{
                "providerID":"anthropic", "id":"claude-opus-5", "limit":{"context":200000, "output":32000},
            }]})),
            ("POST", "/api/session") => {
                created = true;
                (200, json!({"data": {}}))
            }
            ("GET", "/api/session/active") => (200, json!({"data": {}})),
            ("GET", path) if path.contains("/message?") => (200, json!({"data": []})),
            ("GET", path) if path.contains("/message/") => (404, Value::Null),
            ("GET", path) if path.starts_with("/api/session/ses_") => {
                if created {
                    (200, json!({"data": {"agent": DEFAULT_AGENT,
                        "model": {"providerID": "anthropic", "id": "claude-opus-5"}}}))
                } else {
                    (404, Value::Null)
                }
            }
            ("POST", path) if path.ends_with("/prompt") => (200, json!({"data": {}})),
            _ => (404, Value::Null),
        }
    }).await;
    let client = server.client.clone();
    assert!(host
        .seams
        .launch
        .set(Box::new(move || Ok(client.clone())))
        .is_ok());
    let provider = FakeProvider::with_modules(&["aft", "prefrontal-core", "magic-context"]);
    provider
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), "Original system".into());
    let runner = Runner::with_hosts_and_clock(
        store.clone(),
        crate::high_water::test_handle(&store),
        ledger,
        BTreeMap::from([(HARNESS.into(), host.clone() as Arc<dyn Host>)]),
        Some(Arc::new(ProviderHandle(provider))),
        Arc::new(|| 1_000_000),
    )
    .unwrap();
    host.runner.set(Arc::downgrade(&runner)).ok().unwrap();
    fs::create_dir_all(root.join("opencode2-server/data/opencode")).unwrap();
    runner.enable_billing(&root, None).unwrap();
    let endpoint = endpoint::Endpoint::new(runner.clone(), host);
    let mut binding = owner();
    binding.set_folder(root.to_str().unwrap());
    let reference = binding.session_ref().unwrap();
    let send = json!({"method":"session.send", "params":{
        "prompt":"hello", "send_id":"off-mode", "model":{"provider":"anthropic","model":"claude-opus-5"},
        "plan":crate::pi_head::open::tests::head_plan(false, false, false),
    }}).to_string();
    runner.dispatch(&binding, send.as_bytes()).await.unwrap();
    runner.handover_finished_for_test(&reference).await;
    let asked = server.asked.lock().unwrap().clone();
    assert!(
        asked
            .iter()
            .any(|line| line == "POST /api/session HTTP/1.1"),
        "{asked:?}"
    );
    assert!(
        asked
            .iter()
            .any(|line| line.starts_with("POST ") && line.ends_with("/prompt HTTP/1.1")),
        "{asked:?}"
    );

    let record = runner.session(&reference).unwrap().unwrap();
    let native = &record.host.as_ref().unwrap().native_id.0;
    let request = json!({"session_id": native, "step": true, "provider": "anthropic", "model": "claude-opus-5"});
    let (status, reply) = endpoint
        .exchange(endpoint.token(), endpoint::SURFACE, request.clone())
        .await;
    assert_eq!(status.as_u16(), 200, "{reply}");
    assert_eq!(reply["managed"], true);
    // The hook keys media reports by the pending run. Check the report before comparing
    // the rest of the answer to the golden, which predates media reports.
    let mut reply = reply;
    assert!(reply["report"]["run_id"].is_string(), "{reply}");
    reply.as_object_mut().unwrap().remove("report");
    let exchange = format!(
        "POST {}\n{}\n{}\n{}\n",
        endpoint::SURFACE,
        request,
        status.as_u16(),
        reply
    );

    let raw_record = crate::runner::store::Store::open(store)
        .unwrap()
        .snapshot(&reference, |tx| tx.session::<Box<RawValue>>())
        .unwrap()
        .unwrap();
    let roots = fs::read_to_string(root.join("opencode-sessions/roots.json")).unwrap();
    let spec = serde_json::to_string_pretty(&spec).unwrap() + "\n";
    assert!(!workers.exists() && !workers_holder.exists());

    let replacements = [
        (root.to_str().unwrap(), "<root>"),
        (launch_nonce.as_str(), "<launch-nonce>"),
        (record.incarnation.as_str(), "<incarnation>"),
    ];
    for (name, bytes) in [
        ("plugin-exchange.txt", exchange.as_str()),
        ("session-record.json", raw_record.get()),
        ("roots.json", roots.as_str()),
        ("heads-launch-spec.json", spec.as_str()),
    ] {
        let stable = replacements
            .iter()
            .fold(bytes.to_owned(), |text, (actual, placeholder)| {
                text.replace(actual, placeholder)
            });
        compare_golden(name, &stable);
    }
}

fn compare_golden(name: &str, actual: &str) {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("src/opencode2/testdata/off_goldens");
    let expected = fs::read_to_string(dir.join(name)).unwrap();
    assert_eq!(actual, expected, "{name}");
}

#[test]
fn heads_launch_digest_does_not_depend_on_worker_server() {
    let root = tempfile::tempdir().unwrap();
    let executable = root.path().join("opencode");
    let plugin = root.path().join("plugin");
    fs::write(&executable, "stand-in for the same executable").unwrap();
    fs::create_dir(&plugin).unwrap();
    fs::write(plugin.join("index.ts"), "export {}\n").unwrap();
    let off: Config =
        serde_json::from_value(json!({"executable": executable, "plugin": plugin})).unwrap();
    assert!(!off.worker_server);
    let on = Config {
        worker_server: true,
        ..off.clone()
    };
    assert_eq!(
        launch_facts(&off, false).unwrap(),
        launch_facts(&on, false).unwrap()
    );
    assert_eq!(
        launch_digests(&off, false).unwrap().launch,
        launch_digests(&on, false).unwrap().launch
    );
}
