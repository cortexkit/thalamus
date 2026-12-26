use super::prompt_tests::{host, server, Server};
use super::*;
use crate::runner::host::{Host, ModelsUnknown};
use crate::RunnerAssembly;

const FOLDER: &str = "/project with spaces";
const MODEL: &str = "claude-test";
const PROVIDER: &str = "anthropic";

fn host_for_catalog(root: &std::path::Path, server: &Server) -> Opencode2Host {
    let host = host(root, false);
    std::fs::create_dir_all(&host.state_dir).unwrap();
    std::fs::write(
        host.state_dir.join("opencode.json"),
        json!({"plugin": if cfg!(windows) {
            ["file:///C:/bridge", "file:///C:/auth%20plugin"]
        } else {
            ["file:///bridge", "file:///auth%20plugin"]
        }})
        .to_string(),
    )
    .unwrap();
    let client = server.client.clone();
    assert!(host
        .seams
        .launch
        .set(Box::new(move || Ok(client.clone())))
        .is_ok());
    host
}

fn model() -> OpenModel {
    OpenModel {
        provider: PROVIDER.into(),
        id: MODEL.into(),
    }
}

fn bridge() -> Value {
    json!({"id":"thalamus", "source":{"type":"local","path":crate::tests::absolute_path("/bridge")},
        "state":{"status":"active"}})
}

fn settled_plugins() -> Value {
    // A plugin that failed before declaring an id is still accounted for by its path.
    json!({"data":[bridge(), {"source":{"type":"local","path":crate::tests::absolute_path("/auth plugin")},
        "state":{"status":"failed", "error":"disabled", "ref":"err_test"}}]})
}

fn catalog(provider: &str, id: &str) -> Value {
    json!({"data":[{"providerID":provider,"id":id,"limit":{"context":200000,"output":32000}}]})
}

fn requests(server: &Server) -> Vec<&'static str> {
    server
        .asked
        .lock()
        .unwrap()
        .iter()
        .map(|request| {
            let path = request
                .strip_prefix("GET ")
                .unwrap()
                .split_whitespace()
                .next()
                .unwrap();
            let (route, query) = path.split_once('?').unwrap();
            assert_eq!(query, "location[directory]=%2Fproject%20with%20spaces");
            match route {
                "/api/plugin" => "plugin",
                "/api/model" => "model",
                _ => panic!("unexpected request: {request}"),
            }
        })
        .collect()
}

#[tokio::test]
async fn paid_platform_model_route_matches_catalog_provider_and_id_without_switching() {
    let root = tempfile::tempdir().unwrap();
    let server = server(vec![
        (200, settled_plugins()),
        (200, json!({"data": [
            {"providerID":"openai-platform", "id":"shared", "limit":{"context":1000,"output":100}},
            {"providerID":"openai", "id":"shared", "limit":{"context":1000,"output":100}},
            {"providerID":"openai", "id":"subscription-only", "limit":{"context":1000,"output":100}},
            {"providerID":"anthropic-platform", "id":"shared", "limit":{"context":1000,"output":100}},
            {"providerID":"anthropic", "id":"shared", "limit":{"context":1000,"output":100}}
        ]})),
        // Which Claude models the subscription's plugin knows.
        (200, settled_plugins()),
        (200, settled_plugins()),
        (200, catalog("openai-platform", "shared")),
    ])
    .await;
    let host = host_for_catalog(root.path(), &server);
    for (provider, id, wire) in [
        ("openai-platform", "shared", Some("openai.responses")),
        ("openai", "shared", Some("openai.chatgpt_responses")),
        ("anthropic-platform", "shared", Some("anthropic.messages")),
        ("anthropic", "shared", Some("anthropic.messages")),
        ("openai-platform", "subscription-only", None),
    ] {
        let model = OpenModel {
            provider: provider.into(),
            id: id.into(),
        };
        assert_eq!(host.native_model(&model, FOLDER).await.unwrap(), model);
        assert_eq!(
            host.model_route(&model, FOLDER).await.unwrap().as_deref(),
            wire
        );
    }
    assert_eq!(
        requests(&server),
        ["plugin", "model", "plugin", "plugin", "model"]
    );
}

/// The server lists a model as soon as its catalog does, before its sign-in plugin can
/// honor the model's effort levels. A plan naming it is refused, never sent differently.
#[tokio::test]
async fn a_model_the_loaded_sign_in_plugin_cannot_honor_is_refused_until_the_server_is_replaced() {
    let root = tempfile::tempdir().unwrap();
    let auth = root.path().canonicalize().unwrap().join("auth");
    std::fs::create_dir(&auth).unwrap();
    let install = |version: &str| {
        std::fs::write(
            auth.join("package.json"),
            json!({"name":"@cortexkit/opencode-anthropic-auth","version":version}).to_string(),
        )
        .unwrap()
    };
    let plugins = json!({"data":[{"source":{"type":"local","path":auth},
        "state":{"status":"active"}}]});
    let limit = json!({"context":1000000,"output":128000});
    let models = json!({"data":[
        {"providerID":"anthropic","id":"claude-opus-5-5","limit":limit},
        {"providerID":"anthropic","id":"claude-opus-5-6","limit":limit},
        {"providerID":"anthropic-platform","id":"claude-opus-5-6","limit":limit},
    ]});
    // Settle, list, check the plugin: once for each of three reads.
    let answers = std::iter::repeat_with(|| {
        [
            (200, plugins.clone()),
            (200, models.clone()),
            (200, plugins.clone()),
        ]
    });
    let server = server(answers.take(3).flatten().collect()).await;
    let host = host_for_catalog(root.path(), &server);
    std::fs::write(
        host.state_dir.join("opencode.json"),
        json!({"plugin":[launcher::file_uri(&auth).unwrap()]}).to_string(),
    )
    .unwrap();
    let route = async |provider: &str, id: &str| {
        let model = OpenModel {
            provider: provider.into(),
            id: id.into(),
        };
        host.model_route(&model, FOLDER).await.unwrap()
    };
    install("2.26.1");
    assert_eq!(route("anthropic", "claude-opus-5-6").await, None);
    assert!(route("anthropic", "claude-opus-5-5").await.is_some());
    assert!(route("anthropic-platform", "claude-opus-5-6")
        .await
        .is_some());

    install("2.27.0");
    host.publish_catalog(None);
    assert!(route("anthropic", "claude-opus-5-6").await.is_some());

    // The accepted answer belongs to that server, not to the one that replaces it.
    install("2.26.1");
    host.publish_catalog(None);
    assert_eq!(route("anthropic", "claude-opus-5-6").await, None);
    assert_eq!(requests(&server), ["plugin", "model", "plugin"].repeat(3));
}

/// The server listed its models and was then too busy to list its plugins. That says nothing
/// about the models that only a newer sign-in plugin knows.
#[tokio::test]
async fn a_plugin_list_that_cannot_be_read_leaves_only_the_newest_models_unknown() {
    let root = tempfile::tempdir().unwrap();
    let auth = root.path().canonicalize().unwrap().join("anthropic-auth");
    std::fs::create_dir(&auth).unwrap();
    let manifest = json!({"name":"@cortexkit/opencode-anthropic-auth","version":"2.31.1"});
    std::fs::write(auth.join("package.json"), manifest.to_string()).unwrap();
    let plugins = json!({"data":[{"source":{"type":"local","path":auth},
        "state":{"status":"active"}}]});
    let limit = json!({"context":1000000,"output":128000});
    let models = json!({"data":[
        {"providerID":"anthropic","id":"claude-opus-5-5","limit":limit},
        {"providerID":"anthropic","id":"claude-opus-5-6","limit":limit},
    ]});
    let server = server(vec![
        (200, plugins.clone()),
        (200, models.clone()),
        (503, Value::Null),
        (200, plugins.clone()),
        (200, models),
        (200, plugins),
    ])
    .await;
    let host = host_for_catalog(root.path(), &server);
    let settings = json!({"plugin":[launcher::file_uri(&auth).unwrap()]});
    std::fs::write(host.state_dir.join("opencode.json"), settings.to_string()).unwrap();
    let model = OpenModel {
        provider: "anthropic".into(),
        id: "claude-opus-5-6".into(),
    };
    let unknown = host.model_route(&model, FOLDER).await;
    assert!(
        matches!(unknown, Err(ModelsUnknown::Unavailable)),
        "{unknown:?}"
    );
    // Every plugin asks this one as before, so it needs no plugin list.
    let earlier = OpenModel {
        id: "claude-opus-5-5".into(),
        ..model.clone()
    };
    assert!(host.model_route(&earlier, FOLDER).await.unwrap().is_some());
    assert_eq!(requests(&server), ["plugin", "model", "plugin"]);
    let known = host.model_route(&model, FOLDER).await.unwrap();
    assert!(known.is_some());
}

/// A failed catalog read is tried once more, so a transient error does not hide a model.
#[tokio::test]
async fn a_model_list_that_fails_once_is_read_on_the_second_try() {
    let root = tempfile::tempdir().unwrap();
    let server = server(vec![
        (200, settled_plugins()),
        (503, Value::Null),
        (200, settled_plugins()),
        (200, catalog(PROVIDER, MODEL)),
    ])
    .await;
    let host = host_for_catalog(root.path(), &server);
    let route = host
        .model_route(&model(), FOLDER)
        .await
        .expect("the second model read succeeded");
    assert_eq!(route.as_deref(), Some("anthropic.messages"));
    assert_eq!(requests(&server), ["plugin", "model", "plugin", "model"]);
}

#[tokio::test]
async fn a_cold_model_catalog_waits_for_every_plugin_and_the_requested_provider() {
    let root = tempfile::tempdir().unwrap();
    let server = server(vec![
        (200, json!({"data":[]})),
        (200, json!({"data":[bridge()]})),
        (200, settled_plugins()),
        (200, json!({"data":[]})),
        (200, settled_plugins()),
        (200, catalog("built-in", "fallback")),
        (200, settled_plugins()),
        (200, catalog(PROVIDER, MODEL)),
    ])
    .await;
    let host = host_for_catalog(root.path(), &server);
    let route = host
        .model_route(&model(), FOLDER)
        .await
        .expect("the requested provider became ready");
    assert_eq!(route.as_deref(), Some("anthropic.messages"));
    assert_eq!(
        requests(&server),
        ["plugin", "plugin", "plugin", "model", "plugin", "model", "plugin", "model"]
    );
}

#[tokio::test]
async fn a_settled_catalog_can_refuse_an_unlisted_model_of_a_registered_provider() {
    let root = tempfile::tempdir().unwrap();
    let server = server(vec![
        (200, settled_plugins()),
        (200, catalog(PROVIDER, "different")),
    ])
    .await;
    let host = host_for_catalog(root.path(), &server);
    assert_eq!(host.model_route(&model(), FOLDER).await.unwrap(), None);
    assert_eq!(requests(&server), ["plugin", "model"]);
}

/// A provider the server was not started with can never register, so its model is refused
/// without asking the server or waiting for the read budget. `google` counts as started
/// when the auth plugin's own name for its models is.
#[tokio::test]
async fn a_provider_the_server_was_not_started_with_is_refused_at_once() {
    let root = tempfile::tempdir().unwrap();
    let server = server(vec![
        (200, settled_plugins()),
        (200, catalog("google-platform", "gemini-4")),
    ])
    .await;
    let host = host_for_catalog(root.path(), &server);
    let launch = host.state_dir.join("opencode.json");
    let mut settings: Value = serde_json::from_slice(&std::fs::read(&launch).unwrap()).unwrap();
    settings["enabled_providers"] = json!([PROVIDER, "google-platform"]);
    std::fs::write(&launch, settings.to_string()).unwrap();
    let route = async |provider: &str, id: &str| {
        let model = OpenModel {
            provider: provider.into(),
            id: id.into(),
        };
        host.model_route(&model, FOLDER).await
    };
    assert_eq!(route("nope", "m").await.unwrap(), None);
    assert!(requests(&server).is_empty(), "{:?}", requests(&server));
    assert!(route("google", "gemini-4").await.unwrap().is_some());
    assert_eq!(requests(&server), ["plugin", "model"]);
}

#[tokio::test]
async fn a_provider_that_never_registers_leaves_the_model_unknown() {
    let root = tempfile::tempdir().unwrap();
    let answers = std::iter::repeat_with(|| {
        [
            (200, settled_plugins()),
            (200, catalog("built-in", "fallback")),
        ]
    })
    .take(8)
    .flatten()
    .collect();
    let server = server(answers).await;
    let host = host_for_catalog(root.path(), &server);
    // Observe a retry before advancing time to expire the readiness budget.
    let model = model();
    let mut route = std::pin::pin!(host.model_route(&model, FOLDER));
    let expiring = std::cell::Cell::new(false);
    let expire = async {
        while requests(&server).len() < 4 {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        tokio::time::pause();
        expiring.set(true);
        tokio::time::advance(thalamus_harness_opencode::v2::MODEL_READ_BUDGET).await;
    };
    let route = tokio::select! {
        answer = &mut route => {
            assert!(expiring.get(), "the reply did not wait for readiness: {answer:?}");
            answer
        }
        () = expire => route.await,
    };
    assert!(
        matches!(route, Err(ModelsUnknown::Unavailable)),
        "{route:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fresh_install_describes_without_waiting_for_the_server_or_its_catalog() {
    use std::time::Duration;

    let root = tempfile::tempdir().unwrap();
    let (store, ledger) = crate::tests::open(&root.path().join("store.db"));
    let host = Arc::new(Opencode2Host::new(
        ledger.clone(),
        Config {
            executable: root.path().join("not-executed"),
            plugin: root.path().to_owned(),
            loader: None,
            providers: json!({}),
            hosts: Hosts::default(),
            fork_tools: false,
            worker_server: false,
            drain_max_minutes: crate::config::default_drain_max_minutes(),
        },
        root.path(),
    ));
    let (entered, launching) = tokio::sync::oneshot::channel();
    let (release, blocked) = std::sync::mpsc::channel();
    let launch = Mutex::new(Some((entered, blocked)));
    assert!(host
        .seams
        .launch
        .set(Box::new(move || {
            if let Some((entered, blocked)) = launch.lock().unwrap().take() {
                let _ = entered.send(());
                let _ = blocked.recv_timeout(Duration::from_secs(10));
            }
            Err(json!({"code":"stand-in launch failed"}))
        }))
        .is_ok());
    let registered: Arc<dyn Host> = host.clone();
    let runner = crate::runner::Runner::with_hosts(
        store.clone(),
        crate::high_water::test_handle(&store),
        ledger,
        BTreeMap::from([(HARNESS.to_owned(), registered)]),
        None,
    )
    .unwrap();
    let startup = tokio::spawn({
        let runner = runner.clone();
        async move { start(&runner, host).await.unwrap() }
    });
    tokio::time::timeout(Duration::from_secs(2), launching)
        .await
        .unwrap()
        .unwrap();
    let _running = tokio::time::timeout(Duration::from_secs(2), startup)
        .await
        .expect("the module start waited for the server launch")
        .unwrap();
    let binding = crate::runner::stand_in::owner();
    let describe = tokio::time::timeout(
        Duration::from_secs(2),
        runner.dispatch(
            &binding,
            br#"{"method":"role.describe","params":{"serves":true}}"#,
        ),
    )
    .await
    .expect("describe waited for the server launch")
    .unwrap();
    let describe: Value = serde_json::from_str(&describe).unwrap();
    assert_eq!(
        describe["serves"]["harnesses"],
        json!({"claude-code":[], "pi":[]})
    );
    release.send(()).unwrap();
}
