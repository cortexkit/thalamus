//! The runner driving a real OpenCode 2.2.3 server: the module starts the shared server,
//! creates the session, posts the prompt under its own message id, and stores the
//! finished messages the server holds, numbered from 1.
use super::tests::{owner, settle};
use super::Runner;
use serde_json::{json, Value};
use std::sync::Arc;
use subc_protocol::BindIdentity;

struct Kill(std::process::Child);
impl Drop for Kill {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// The stand-in model: an OpenAI-compatible server on loopback that answers each turn.
fn stand_in_model(repo: &std::path::Path) -> (Kill, u16) {
    use std::io::BufRead;
    let mut model = std::process::Command::new("python3")
        .arg(repo.join("probes/opencode/mock_provider.py"))
        .current_dir(repo.join("probes/opencode"))
        .stdout(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let mut line = String::new();
    std::io::BufReader::new(model.stdout.take().unwrap())
        .read_line(&mut line)
        .unwrap();
    let port = line
        .trim()
        .parse()
        .expect("the stand-in model published no port");
    (Kill(model), port)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.2.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_session_runs_a_turn_and_stores_it() {
    let executable = std::path::PathBuf::from(
        std::env::var_os("THALAMUS_OPENCODE2_BIN")
            .expect("set THALAMUS_OPENCODE2_BIN to OpenCode 2.2.3"),
    );
    let repo = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let (_model, port) = stand_in_model(&repo);
    let root = crate::tests::scratch::scratch("real-opencode2");
    let (store, ledger) = crate::tests::open(&root.join("store.db"));
    let config = crate::opencode2::Config {
        executable,
        plugin: repo.join("opencode2-plugin/thalamus"),
        providers: json!({
            "model": "probe/probe",
            "enabled_providers": ["probe"],
            "provider": {"probe": {
                "npm": "@ai-sdk/openai-compatible",
                "name": "Loopback probe",
                "options": {"baseURL": format!("http://127.0.0.1:{port}/v1"), "apiKey": "fake"},
                "models": {"probe": {"name": "Probe", "limit": {"context": 32768, "output": 1024}}},
            }},
        }),
        hosts: Default::default(),
    };
    let host = Arc::new(crate::opencode2::Opencode2Host::new(
        ledger.clone(),
        config,
        &root,
    ));
    let runner = Runner::with_hosts(
        store.clone(),
        crate::high_water::test_handle(&store),
        ledger,
        std::collections::BTreeMap::from([(
            crate::opencode2::HARNESS.to_owned(),
            host.clone() as Arc<dyn super::host::Host>,
        )]),
        None,
    )
    .unwrap();
    // As a module start does: the watcher ends runs whose host went quiet.
    let _watcher = runner.spawn_watcher();
    let running = crate::opencode2::start(&runner, host.clone())
        .await
        .unwrap();
    host.start_server()
        .await
        .unwrap_or_else(|error| panic!("the OpenCode 2 server did not start: {error}"));
    let project = root.join("project");
    std::fs::create_dir_all(&project).unwrap();
    let mut binding = owner();
    binding.identity = BindIdentity::new(crate::opencode2::HARNESS, "real-session");
    binding.set_folder(&project);
    let call = |method: &'static str, params: Value| {
        let runner = runner.clone();
        let binding = binding.clone();
        async move {
            let body = json!({"method": method, "params": params}).to_string();
            runner
                .dispatch(&binding, body.as_bytes())
                .await
                .map(|text| serde_json::from_str::<Value>(&text).unwrap())
        }
    };
    let send = json!({"prompt": "Say hello.", "send_id": "real-1",
        "model": {"provider": "probe", "model": "probe"}});
    // A send answers `pending` until its run starts; replaying it names the run.
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(120);
    let run_id = loop {
        let reply = call("session.send", send.clone())
            .await
            .unwrap_or_else(|refusal| panic!("send refused: {refusal:?}"));
        if !reply["run_id"].is_null() {
            break reply["run_id"].clone();
        }
        assert_eq!(reply["state"], "pending", "{reply}");
        assert!(
            tokio::time::Instant::now() < deadline,
            "no run started: {reply}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    };
    let status = settle(&runner, &binding, &run_id, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    let read = call("session.read", json!({"from_ordinal": 1, "limit": 20}))
        .await
        .unwrap_or_else(|refusal| panic!("read refused: {refusal:?}"));
    let entries = read["messages"]
        .as_array()
        .unwrap_or_else(|| panic!("not a read page: {read}"));
    let roles: Vec<&str> = entries
        .iter()
        .filter_map(|entry| entry["message"]["type"].as_str())
        .collect();
    assert_eq!(roles.first(), Some(&"user"), "{read}");
    assert!(roles.contains(&"assistant"), "{read}");
    let ordinals: Vec<u64> = entries
        .iter()
        .filter_map(|entry| entry["ordinal"].as_u64())
        .collect();
    assert_eq!(ordinals.first(), Some(&1), "{read}");
    assert!(
        entries[0]["message"].to_string().contains("Say hello."),
        "{read}"
    );
    running.shutdown().await;
}
