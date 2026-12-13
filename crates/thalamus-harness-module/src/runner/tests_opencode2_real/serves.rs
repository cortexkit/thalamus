use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN and a private stand-in provider"]
async fn real_opencode2_serves_uses_the_catalog_and_excludes_an_unsupported_driver() {
    let root = crate::tests::scratch::scratch("real-opencode2-serves");
    let (store, ledger) = crate::tests::open(&root.join("store.db"));
    let repo = std::path::Path::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../thalamus-harness-module"
    ))
    .join("../..");
    let (_model, port) = stand_in_model(&repo, false);
    let config = crate::opencode2::Config {
        executable: std::env::var_os("THALAMUS_OPENCODE2_BIN")
            .expect("set THALAMUS_OPENCODE2_BIN to OpenCode 2.4.3")
            .into(),
        plugin: repo.join("opencode2-plugin/thalamus"),
        loader: None,
        providers: json!({
            "model": "opencode-go/probe",
            "enabled_providers": ["opencode-go"],
            "provider": {"opencode-go": {
                "npm": "@ai-sdk/openai-compatible",
                "name": "Loopback probe",
                "options": {"baseURL": format!("http://127.0.0.1:{port}/v1"), "apiKey": "fake"},
                "models": {
                    "probe": {"name": "Probe", "limit": {"context": 32768, "output": 1024}},
                    "wide": {"name": "Wide", "limit": {"context": 1_000_000, "output": 32_000}},
                    "unsupported": {
                        "name": "Unsupported", "limit": {"context": 32768, "output": 1024},
                        "provider": {"npm": "@ai-sdk/anthropic"}
                    }
                }
            }}
        }),
        hosts: Default::default(),
        fork_tools: false,
        worker_server: false,
        drain_max_minutes: crate::config::default_drain_max_minutes(),
    };
    let (runner, running, watcher) = Rig::open(
        &store,
        &ledger,
        &config,
        &root,
        &FakeProvider::with_modules(&[]),
        None,
        store.epoch().max(1),
        None,
        None,
        &crate::module_secrets::Secrets::stand_in(),
    )
    .await;
    // `role.describe` must find the first catalog without a model request or explicit start.
    let binding = crate::runner::stand_in::owner();
    let answer = tokio::time::timeout(std::time::Duration::from_secs(20), async {
        loop {
            let raw = runner
                .dispatch(
                    &binding,
                    br#"{"method":"role.describe","params":{"serves":true}}"#,
                )
                .await
                .unwrap();
            let answer: Value = serde_json::from_str(&raw).unwrap();
            if answer["serves"]["harnesses"].get("opencode2").is_some() {
                break (raw, answer);
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    })
    .await;
    let rows = if answer.is_ok() {
        let host = running.host();
        let client = host.fork_client().await.unwrap();
        let (directory, _) = host.settle_served_models(&client).await.unwrap();
        client.models(directory).await.unwrap()
    } else {
        vec![]
    };
    watcher.abort();
    running.shutdown().await;
    let (raw, answer) =
        answer.expect("the advertised catalog should be ready before the fallback bound");
    assert!(
        rows.iter().any(|row| row["providerID"] == "opencode-go"
            && row["id"] == "unsupported"
            && row["package"] == "@opencode/ai/providers/anthropic"),
        "{rows:?}"
    );
    // OpenCode merges its bundled catalog into the stand-in provider. Check the
    // whole live list, but pin both stand-in models and the rejected one separately
    // so disclosing no models or using the wrong driver field still fails this test.
    let expected: std::collections::BTreeSet<_> = rows
        .iter()
        .filter_map(|row| {
            if row["providerID"] != "opencode-go" || row["enabled"] != true {
                return None;
            }
            let (_, driver) = row["package"].as_str().unwrap().rsplit_once('/').unwrap();
            if matches!(driver, "anthropic" | "google" | "google-vertex") {
                return None;
            }
            Some(row["id"].as_str().unwrap())
        })
        .collect();
    let models = answer["serves"]["harnesses"]["opencode2"][0]["models"]
        .as_array()
        .unwrap();
    assert!(models.contains(&json!("probe")) && models.contains(&json!("wide")));
    assert!(!models.contains(&json!("unsupported")));
    assert_eq!(
        answer["serves"]["harnesses"],
        json!({
            "claude-code": [], "pi": [],
            "opencode2": [{"provider": "opencode-go", "models": expected}],
        })
    );
    if let Some(output) = std::env::var_os("THALAMUS_RECORD_ROUTING_RUNNER") {
        std::fs::write(
            std::path::PathBuf::from(output).join("describe-serves.json"),
            raw,
        )
        .unwrap();
    }
}
