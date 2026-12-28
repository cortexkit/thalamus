//! A model that Model Catalog learns while the server runs, on the real OpenCode.

use super::*;
use crate::management::OpenModel;
use crate::model_facts::publish_trusted_models;
use std::time::Duration;

use super::claude_limit_evidence as claude_limit;

/// OpenCode asks for its model list every five minutes.
const ASKED_WITHIN: Duration = Duration::from_secs(360);

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "OpenCode and two installed sign-in packages; synthetic provider"]
async fn real_opencode2_applies_opus_effort_on_both_a_key_and_a_subscription() {
    use super::catalog_withdrawn_sends::{loopback_plugins, Upstream};
    use crate::vault_relay::stand_in::ACCOUNT;
    use thalamus_harness_opencode::host::Login;
    let fixture = tempfile::tempdir().unwrap();
    let upstream = Upstream::start(fixture.path());
    let [first, last] = loopback_plugins(fixture.path());
    let packages =
        std::path::PathBuf::from(std::env::var_os("THALAMUS_TEST_OPENCODE_AUTH_PACKAGES").unwrap());
    let mut hosts = crate::opencode2::Hosts {
        plugins: ["anthropic-auth", "claustrum-auth"]
            .map(|p| {
                packages
                    .join(p)
                    .join("node_modules/@cortexkit")
                    .join(format!("opencode-{p}"))
                    .canonicalize()
                    .unwrap()
            })
            .to_vec(),
        logins: vec![
            Login {
                provider: "anthropic".into(),
                method: "native-claude-vault".into(),
                plugin: Some("anthropic-auth".into()),
            },
            Login {
                provider: "anthropic-platform".into(),
                method: "claustrum-auth".into(),
                plugin: Some("claustrum-auth".into()),
            },
        ],
        ..Default::default()
    };
    hosts.plugins.insert(0, first);
    hosts.plugins.push(last);
    hosts.env.insert(
        "PI_TEST_UPSTREAM".into(),
        format!("http://127.0.0.1:{}", upstream.1),
    );
    hosts.env.insert(
        "PI_TEST_FETCH_LOG".into(),
        fixture.path().join("fetch.log").display().to_string(),
    );
    let id = claude_limit::MODEL;
    let rig = Rig::start_configured_host(
        "ocvariants",
        None,
        hosts,
        false,
        Some(true),
        (None, None),
        |root, config| {
            crate::model_facts::publish_opus(root);
            config.hosts.env.insert(
                "OPENCODE_CLAUSTRUM_AUTH_STATE_DIR".into(),
                root.join("claustrum").display().to_string(),
            );
            config.providers["enabled_providers"] =
                json!(["probe", "anthropic", "anthropic-platform"]);
        },
    )
    .await;
    let vault = &rig.vault.as_ref().unwrap().vault;
    vault.serve_account("oauth:anthropic", "synthetic-subscription");
    vault.serve_account("apikey:anthropic", "synthetic-platform");
    vault.refresh_usage();
    let rows = server_api(&rig, "GET", "/api/model", None);
    let mut both = vec![];
    for row in rows["data"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| row["id"] == id || row["modelID"] == id)
    {
        let variants = row["variants"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|v| v["id"].clone())
            .collect::<Vec<_>>();
        both.push((row["providerID"].clone(), variants));
    }
    let routing = crate::routing::tests::Fake::new();
    rig.runner
        .set_routing(crate::routing::Relay::new(routing.clone()));
    for (provider, credential) in [
        ("anthropic-platform", "apikey:anthropic"),
        ("anthropic", "oauth:anthropic"),
    ] {
        let expected = ["low", "medium", "high", "xhigh", "max"].map(Value::from);
        assert!(
            both.iter()
                .any(|(name, levels)| name == provider && levels.as_slice() == expected),
            "{provider}: {both:?}"
        );
        *routing.answer.lock().unwrap() =
            Ok(json!({"account":{"account_id":ACCOUNT,"credential_id":credential}}));
        for variant in ["medium", "xhigh"] {
            let before = upstream.captures().len();
            let chat = rig.binding(&format!("ses_effort_{provider}_{variant}"));
            let result = rig
                .turn(
                    &chat,
                    json!({
                        "send_id":variant, "prompt":"Say hello.", "plan":plan(&["prefrontal-core"]),
                        "model":{"provider":provider,"model":id,"variant":variant}
                    }),
                )
                .await;
            let captures = upstream.captures();
            let requests = &captures[before..];
            assert_eq!(
                result["state"], "completed",
                "{provider} {variant}: {result}"
            );
            assert_eq!(requests.len(), 1);
            assert_eq!(requests[0]["model"], id);
            assert_eq!(requests[0]["effort"], variant);
            assert_eq!(requests[0]["paid"], provider == "anthropic-platform");
            if provider == "anthropic" {
                assert_eq!(
                    requests[0]["authorization"],
                    "Bearer synthetic-subscription"
                );
            }
        }
    }
    rig.running.shutdown().await;
}

fn list(models: &[&str], unused: &str) -> Value {
    let provider = |id: &str, models: &[&str]| {
        let models = models.iter().map(|model| {
            let facts = json!({"id": model, "name": model, "release_date": "2026-07-09",
                "attachment": false, "reasoning": false, "tool_call": true,
                "temperature": true, "limit": {"context": 64_000, "output": 1_024},
                "modalities": {"input": ["text"], "output": ["text"]}});
            (model.to_string(), facts)
        });
        json!({"id": id, "name": id, "env": [], "npm": "@ai-sdk/openai-compatible",
            "models": models.collect::<serde_json::Map<_, _>>()})
    };
    json!({"listed": provider("listed", models), "unused": provider("unused", &[unused])})
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.6.7 in THALAMUS_OPENCODE2_BIN and THALAMUS_TEST_HOLDER_IMAGE; loopback stand-in model; takes six minutes"]
async fn real_opencode2_takes_a_new_model_while_it_runs() {
    let rig = Rig::start_configured_host(
        "oclivemodels",
        None,
        Default::default(),
        false,
        None,
        (None, None),
        |root, config| {
            publish_trusted_models(root, 42, Some(&list(&["first"], "one")), None);
            let providers = &mut config.providers;
            let enabled = providers["enabled_providers"].as_array_mut().unwrap();
            enabled.push(json!("listed"));
            let options = providers["provider"]["probe"]["options"].clone();
            providers["provider"]["listed"] = json!({"options": options});
        },
    )
    .await;
    let config = Arc::new(crate::config::LaunchConfig {
        model_facts_enabled: true,
        opencode2: Some(rig.config.clone()),
        ..Default::default()
    });
    // The rig built its own at the start; this one is the test's to change.
    let compat = Arc::new(crate::wire::start_compat(&rig.root, config.clone()));
    rig.running.host().set_compat(compat.clone());
    let publish = |version: i64, list: &Value| {
        let paths = publish_trusted_models(&rig.root, version, Some(list), None);
        compat.update_model_paths(&rig.root, config.clone(), paths);
    };

    let chat = rig.binding("ses_listed");
    let folder = rig.root.join("project-ses_listed");
    let turn = |model: &str| {
        json!({"prompt": "Hello", "send_id": model, "plan": plan(&["prefrontal-core"]),
            "model": {"provider": "listed", "model": model}})
    };
    let first = rig.turn(&chat, turn("first")).await;
    assert_eq!(first["state"], "completed", "{first}");
    let limits = async |model: &str| {
        let model = OpenModel {
            provider: "listed".into(),
            id: model.into(),
        };
        let host = rig.running.host();
        host.listed_limits(&model, folder.to_str().unwrap())
            .await
            .unwrap()
    };
    assert_eq!(limits("first").await, Some((64_000, 1_024)));
    assert_eq!(limits("later").await, None);
    let server = rig.running.server_pid().await.unwrap();
    let own_list = || -> Value {
        let own = rig.running.host().own_paths(&compat.model_paths().unwrap());
        serde_json::from_slice(&std::fs::read(own.models.unwrap()).unwrap()).unwrap()
    };
    assert!(own_list()["unused"].is_null());

    // A reply is under way all along.
    let working = rig.binding("ses_working");
    rig.model_hold(true);
    let send = json!({"prompt": "long-turn", "send_id": "long-turn"});
    let long = started(&rig, &working, send).await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    let request = |capture: &Value| capture["body"].to_string().contains("long-turn");
    while !rig.captures().iter().any(request) {
        assert!(tokio::time::Instant::now() < deadline, "no model request");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    publish(43, &list(&["first", "later"], "two"));
    let deadline = tokio::time::Instant::now() + ASKED_WITHIN;
    while limits("later").await.is_none() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the new model never came: {}",
            own_list()
        );
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
    assert_eq!(rig.running.server_pid().await, Some(server));
    let later = rig.turn(&chat, turn("later")).await;
    assert_eq!(later["state"], "completed", "{later}");
    let asked = rig.captures().last().unwrap()["body"]["model"].clone();
    assert_eq!(asked, "later");

    rig.model_hold(false);
    let long = settle(&rig.runner, &working, &long, 90).await;
    assert_eq!(long["state"], "completed", "{long}");
    assert_eq!(rig.running.server_pid().await, Some(server));
    rig.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.6.7 in THALAMUS_OPENCODE2_BIN, THALAMUS_TEST_HOLDER_IMAGE and anthropic-auth 2.32.0 in THALAMUS_TEST_OPENCODE_AUTH_PACKAGES"]
async fn real_opencode2_applies_a_changed_claude_limit_without_restarting() {
    use super::catalog_withdrawn_sends::{loopback_plugins, server_logs, Upstream};
    use crate::vault_relay::stand_in::ACCOUNT;
    use claude_limit::{Evidence, CONTEXT, FULL_ID, MODEL, OUTPUT_A, OUTPUT_B};
    use thalamus_harness_opencode::host::Login;

    let packages = std::env::var_os("THALAMUS_TEST_OPENCODE_AUTH_PACKAGES")
        .expect("THALAMUS_TEST_OPENCODE_AUTH_PACKAGES must hold the Anthropic sign-in install");
    let plugin = std::path::PathBuf::from(packages)
        .join("anthropic-auth/node_modules/@cortexkit/opencode-anthropic-auth")
        .canonicalize()
        .unwrap();
    let fixture = tempfile::tempdir().unwrap();
    let upstream = Upstream::start(fixture.path());
    let [first, last] = loopback_plugins(fixture.path());
    let hosts = crate::opencode2::Hosts {
        plugins: vec![first, plugin, last],
        logins: vec![Login {
            provider: "anthropic".into(),
            method: "native-claude-vault".into(),
            plugin: Some("anthropic-auth".into()),
        }],
        env: [
            (
                "PI_TEST_UPSTREAM".into(),
                format!("http://127.0.0.1:{}", upstream.1),
            ),
            (
                "PI_TEST_FETCH_LOG".into(),
                fixture.path().join("fetch.log").display().to_string(),
            ),
        ]
        .into(),
        ..Default::default()
    };
    let rig = Rig::start_configured_host(
        "occlaudelimit",
        None,
        hosts,
        false,
        Some(true),
        (None, None),
        |root, config| {
            publish_claude_facts(root, 42, OUTPUT_A);
            config.providers["enabled_providers"] = json!(["probe", "anthropic"]);
        },
    )
    .await;
    let vault = &rig.vault.as_ref().unwrap().vault;
    let token = "anthropic-loopback-token";
    vault.serve_account("oauth:anthropic", token);
    vault.refresh_usage();
    let routing = crate::routing::tests::Fake::new();
    *routing.answer.lock().unwrap() = Ok(json!({"account": {
        "account_id": ACCOUNT, "credential_id": "oauth:anthropic"
    }}));
    rig.runner.set_routing(crate::routing::Relay::new(routing));

    let config = Arc::new(crate::config::LaunchConfig {
        model_facts_enabled: true,
        opencode2: Some(rig.config.clone()),
        ..Default::default()
    });
    let compat = Arc::new(crate::wire::start_compat(&rig.root, config.clone()));
    let host = rig.running.host();
    host.set_compat(compat.clone());
    let own = host.own_paths(&compat.model_paths().unwrap());
    let assert_plugin_supplies_model = || {
        let native_list: Value =
            serde_json::from_slice(&std::fs::read(own.models.as_ref().unwrap()).unwrap()).unwrap();
        assert!(native_list["anthropic"]["models"][MODEL].is_null());
    };
    let chat = rig.binding("ses_claude_limit");
    let folder = rig.root.join("project-ses_claude_limit");
    let model = OpenModel {
        provider: "anthropic".into(),
        id: MODEL.into(),
    };
    let limits = async || host.listed_limits(&model, folder.to_str().unwrap()).await;
    let turn = async |phase: &str| {
        let before = upstream.captures().len();
        let status = rig
            .turn(
                &chat,
                json!({"prompt": "Say hello.", "send_id": phase,
            "plan": plan(&["prefrontal-core"]),
            "model": {"provider": "anthropic", "model": MODEL}}),
            )
            .await;
        assert_eq!(status["state"], "completed", "{status}");
        let captures = upstream.captures();
        let request = captures[before..]
            .iter()
            .find(|request| {
                request["path"] == "/v1/messages"
                    && request["model"] == MODEL
                    && request["authorization"] == format!("Bearer {token}")
            })
            .expect("the Claude request did not reach the loopback with the stand-in vault token");
        request["max_tokens"].as_u64()
    };

    let pid = rig.running.server_pid().await.unwrap();
    let mut evidence = Evidence::new("opencode2", FULL_ID);
    assert_plugin_supplies_model();
    assert_eq!(
        evidence.facts("before", &own.facts)["models"][FULL_ID]["limit"]["output"],
        OUTPUT_A
    );
    let before = limits().await.unwrap_or_else(|error| {
        panic!(
            "the initial OpenCode model list was unavailable: {error:?}; {}",
            server_logs(&rig.root)
        )
    });
    evidence.observed("before", Some(pid), before);
    if before != Some((CONTEXT, OUTPUT_A)) {
        // The runner filters models against the active plugin's compatibility list.
        // Show whether the raw server or that filter left the model out.
        let rows = server_api(&rig, "GET", "/api/model", None);
        let claude: Vec<_> = rows["data"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|row| row["providerID"] == "anthropic")
            .map(|row| json!({"id": row["id"], "modelID": row["modelID"], "limit": row["limit"]}))
            .collect();
        eprintln!("OpenCode's raw Anthropic rows: {claude:?}");
    }
    assert_eq!(
        before,
        Some((CONTEXT, OUTPUT_A)),
        "OpenCode did not list the initial plugin limit: {}",
        server_logs(&rig.root)
    );
    evidence.request("before", turn("before").await);

    let paths = publish_claude_facts(&rig.root, 43, OUTPUT_B);
    compat.update_model_paths(&rig.root, config, paths);
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let facts: Value = serde_json::from_slice(&std::fs::read(&own.facts).unwrap()).unwrap();
            if facts["catalog_version"] == 43 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    })
    .await
    .expect("the module never updated the running OpenCode server's facts file");
    assert_plugin_supplies_model();
    assert_eq!(
        evidence.facts("after", &own.facts)["models"][FULL_ID]["limit"]["output"],
        OUTPUT_B
    );

    // Both OpenCode's fetch and the module's read of OpenCode's model list run every five
    // minutes. The second can miss the first and see the new rows only on its next read.
    let mut seen = before;
    let refreshed = tokio::time::timeout(Duration::from_secs(660), async {
        loop {
            seen = limits().await.ok().flatten();
            if seen == Some((CONTEXT, OUTPUT_B)) {
                break;
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    })
    .await;
    let after_pid = rig.running.server_pid().await;
    evidence.observed("after", after_pid, seen);
    assert_eq!(after_pid, Some(pid), "the OpenCode server restarted");
    assert!(refreshed.is_ok(), "OpenCode PID {pid} kept listing {seen:?} for {FULL_ID} after its facts file changed to output {OUTPUT_B}");
    evidence.request("after", turn("after").await);
    assert_eq!(rig.running.server_pid().await, Some(pid));
    rig.running.shutdown().await;
}

fn publish_claude_facts(
    root: &std::path::Path,
    version: i64,
    output: u64,
) -> crate::model_facts::Paths {
    // Keep an Anthropic provider in models.dev for the plugin to extend. Publish the
    // Opus row only in the companion facts file so the native list can't supply its limit.
    let sonnet = "claude-sonnet-5-5";
    let native = json!({"anthropic": {
        "id": "anthropic", "name": "Anthropic", "env": [], "npm": "@ai-sdk/anthropic",
        "models": {sonnet: {
            "id": sonnet, "name": "Claude Sonnet 5.5", "release_date": "2026-07-09",
            "attachment": false, "reasoning": false, "tool_call": true, "temperature": false,
            "limit": {"context": 200_000, "output": 32_000},
            "modalities": {"input": ["text"], "output": ["text"]}
        }}
    }});
    let scratch = tempfile::tempdir().unwrap();
    let rendered = claude_limit::publish(scratch.path(), version, output);
    let paths = publish_trusted_models(root, version, Some(&native), None);
    let facts = paths
        .facts
        .with_file_name(rendered.facts.file_name().unwrap());
    std::fs::copy(rendered.facts, &facts).unwrap();
    std::fs::remove_file(&paths.facts).unwrap();
    crate::model_facts::Paths { facts, ..paths }
}
