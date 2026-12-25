//! A model that Model Catalog learns while the server runs, on the real OpenCode.

use super::*;
use crate::management::OpenModel;
use crate::model_facts::publish_trusted_models;
use std::time::Duration;

/// OpenCode asks for its model list every five minutes.
const ASKED_WITHIN: Duration = Duration::from_secs(360);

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
